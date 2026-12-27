//! `pipeline`: a synthetic RTP sender on the loopback becomes a playable WebM
//! with the statistics the manifest needs. Runs wherever GStreamer is installed (the build image, CI).

use crate::compose::{compose, ComposeOptions};
use crate::pipeline::{h264_frame_bits, PipelineEvent, TrackPipeline, TrackPipelineOptions};
use crate::policy::Policy;
use crate::spool::{Manifest, TrackManifest};
use crate::wire::{
    AllocateTrack, PeerInfo, Policy as ManifestPolicy, RtpCodec, RtpEncoding,
    RtpHeaderExtensionParameters, RtpParameters, StopReason, TrackKind,
};
use gst::prelude::*;
use gstreamer as gst;
use std::net::UdpSocket;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// The pipeline tests bind real ports: one at a time, or two tests pick the same free pair.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

/// Two free consecutive UDP ports on the loopback (RTP even, RTCP odd), as the allocator hands out.
fn free_port_pair() -> (u16, u16) {
    for port in (47000..48000).step_by(2) {
        let rtp = UdpSocket::bind(("127.0.0.1", port));
        let rtcp = UdpSocket::bind(("127.0.0.1", port + 1));
        if rtp.is_ok() && rtcp.is_ok() {
            return (port, port + 1);
        }
    }
    panic!("no free port pair");
}

fn vp8_track(track_id: &str) -> AllocateTrack {
    AllocateTrack {
        recording_id: "r-test".into(),
        track_id: track_id.into(),
        peer_id: "p1".into(),
        kind: TrackKind::Webcam,
        codec: "video/VP8".into(),
        clock_rate: 90000,
        rtp_parameters: RtpParameters {
            codecs: vec![RtpCodec {
                mime_type: "video/VP8".into(),
                payload_type: 101,
                clock_rate: 90000,
                channels: None,
                parameters: Default::default(),
            }],
            encodings: vec![RtpEncoding {
                ssrc: Some(0x1234_5678),
                rtx: None,
            }],
            header_extensions: vec![],
        },
    }
}

/// `videotestsrc → vp8enc → rtpvp8pay → udpsink`, `frames` frames at 30 fps, run to EOS.
fn send_vp8(port: u16, frames: i32) {
    let pipeline = gst::parse::launch(&format!(
        "videotestsrc num-buffers={frames} pattern=ball ! video/x-raw,width=320,height=180,framerate=30/1 \
         ! vp8enc deadline=1 keyframe-max-dist=15 ! rtpvp8pay pt=101 ssrc=305419896 mtu=1200 \
         ! udpsink host=127.0.0.1 port={port} sync=true"
    ))
    .expect("sender pipeline");
    pipeline.set_state(gst::State::Playing).unwrap();
    let bus = pipeline.bus().unwrap();
    let _ = bus.timed_pop_filtered(
        gst::ClockTime::from_seconds(30),
        &[gst::MessageType::Eos, gst::MessageType::Error],
    );
    let _ = pipeline.set_state(gst::State::Null);
}

/// Decoded frames in a WebM file, through the same demux/decode chain compose uses.
fn decoded_frames(path: &std::path::Path) -> u64 {
    let pipeline = gst::parse::launch(&format!(
        "filesrc location=\"{}\" ! matroskademux ! vp8dec ! fakesink name=sink",
        path.display()
    ))
    .expect("probe pipeline");
    let sink = pipeline
        .downcast_ref::<gst::Bin>()
        .unwrap()
        .by_name("sink")
        .unwrap();
    let frames = Arc::new(Mutex::new(0u64));
    {
        let frames = frames.clone();
        sink.static_pad("sink")
            .unwrap()
            .add_probe(gst::PadProbeType::BUFFER, move |_, _| {
                *frames.lock().unwrap() += 1;
                gst::PadProbeReturn::Ok
            });
    }
    pipeline.set_state(gst::State::Playing).unwrap();
    let bus = pipeline.bus().unwrap();
    let msg = bus.timed_pop_filtered(
        gst::ClockTime::from_seconds(30),
        &[gst::MessageType::Eos, gst::MessageType::Error],
    );
    let _ = pipeline.set_state(gst::State::Null);
    if let Some(gst::MessageView::Error(e)) = msg.as_ref().map(|m| m.view()) {
        panic!("probe error: {}", e.error());
    }
    let n = *frames.lock().unwrap();
    n
}

#[test]
fn synthetic_vp8_stream_becomes_a_playable_webm_with_stats() {
    let _serial = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    gst::init().unwrap();
    let dir = std::env::temp_dir().join(format!("recorder-pipeline-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("t1.webm");
    let (rtp_port, rtcp_port) = free_port_pair();
    let track = vp8_track("t1");
    let events: Arc<Mutex<Vec<PipelineEvent>>> = Arc::new(Mutex::new(Vec::new()));
    let sink_events = events.clone();
    let pipeline = TrackPipeline::start(TrackPipelineOptions {
        track: &track,
        rtp_port,
        rtcp_port,
        bind_ip: "127.0.0.1",
        file: &file,
        jitter_buffer_ms: 200,
        started: Instant::now(),
        on_event: Box::new(move |e| sink_events.lock().unwrap().push(e)),
    })
    .expect("track pipeline");
    // Nobody listens there; the pipeline still has a valid RTCP target.
    pipeline.connect_rtcp("127.0.0.1", rtcp_port);

    send_vp8(rtp_port, 60);
    // The sender is gone; as the controller does on release, say so before the jitter buffer times out, or the
    // packet it still waits for would count as lost.
    pipeline.mark_stopping();
    std::thread::sleep(Duration::from_millis(600));
    pipeline.stop(Duration::from_secs(5));

    let stats = pipeline.stats.lock().unwrap();
    assert!(stats.packets >= 60, "packets received: {}", stats.packets);
    assert_eq!(
        stats.packets_lost, 0,
        "loss on the loopback: {:?}",
        stats.gaps
    );
    assert!(stats.first_rtp_ts.is_some(), "first RTP timestamp recorded");
    assert!(
        stats.start_t.is_some() && stats.end_t > stats.start_t.unwrap(),
        "start/end t"
    );
    assert!(stats.bytes > 0);
    drop(stats);

    let size = std::fs::metadata(&file).map(|m| m.len()).unwrap_or(0);
    assert!(size > 10_000, "webm written: {size} bytes");
    let frames = decoded_frames(&file);
    assert!(frames >= 55, "decoded frames: {frames}");
    assert!(
        !events
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, PipelineEvent::Error(_))),
        "no pipeline errors"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

fn rss_mb() -> u64 {
    let statm = std::fs::read_to_string("/proc/self/statm").unwrap_or_default();
    statm
        .split_whitespace()
        .nth(1)
        .and_then(|p| p.parse::<u64>().ok())
        .unwrap_or(0)
        * 4096
        / (1024 * 1024)
}

/// Stopping a pipeline with a full jitter buffer must not allocate for every packet it flushes (an 8 GB host went down
/// on it: gigabytes at "capture stopping", per track).
#[test]
fn stopping_with_a_full_jitter_buffer_does_not_balloon() {
    let _serial = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    gst::init().unwrap();
    let dir = std::env::temp_dir().join(format!("recorder-pipeline-stop-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("t2.webm");
    let (rtp_port, rtcp_port) = free_port_pair();
    let track = vp8_track("t2");
    let pipeline = TrackPipeline::start(TrackPipelineOptions {
        track: &track,
        rtp_port,
        rtcp_port,
        bind_ip: "127.0.0.1",
        file: &file,
        jitter_buffer_ms: 3000,
        started: Instant::now(),
        on_event: Box::new(|_| {}),
    })
    .expect("track pipeline");
    pipeline.connect_rtcp("127.0.0.1", rtcp_port);
    send_vp8(rtp_port, 150);
    let before = rss_mb();
    let t = Instant::now();
    pipeline.stop(Duration::from_secs(10));
    let after = rss_mb();
    eprintln!(
        "stop took {} ms, rss {} MB -> {} MB, packets {}",
        t.elapsed().as_millis(),
        before,
        after,
        pipeline.stats.lock().unwrap().packets
    );
    assert!(after < before + 200, "stop allocated {} MB", after - before);
}

#[test]
fn video_orientation_extension_is_read_in_both_header_forms() {
    use crate::pipeline::rtp_extension_value;
    // One-byte form (0xBEDE): id 13, length 1, value 0b0011 (rotation 270, no flip), then padding.
    let one = [
        0x90, 0x60, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0xBE, 0xDE, 0, 1, 0xD0, 0x03, 0, 0,
    ];
    assert_eq!(rtp_extension_value(&one, 13), Some(0x03));
    assert_eq!(rtp_extension_value(&one, 4), None);
    // Two-byte form (0x1000): id 13, length 1, value 1 (rotation 90).
    let two = [
        0x90, 0x60, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0x10, 0x00, 0, 1, 13, 1, 0x01, 0,
    ];
    assert_eq!(rtp_extension_value(&two, 13), Some(0x01));
    // No extension bit: nothing.
    let none = [0x80, 0x60, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0];
    assert_eq!(rtp_extension_value(&none, 13), None);
}

fn h264_track(track_id: &str, profile_level_id: &str, cvo_ext_id: Option<u8>) -> AllocateTrack {
    let mut parameters = serde_json::Map::new();
    parameters.insert("level-asymmetry-allowed".into(), 1.into());
    parameters.insert("packetization-mode".into(), 1.into());
    parameters.insert("profile-level-id".into(), profile_level_id.into());
    let header_extensions = cvo_ext_id
        .map(|id| {
            vec![RtpHeaderExtensionParameters {
                uri: "urn:3gpp:video-orientation".into(),
                id,
            }]
        })
        .unwrap_or_default();
    AllocateTrack {
        recording_id: "r-h264-test".into(),
        track_id: track_id.into(),
        peer_id: "p1".into(),
        kind: TrackKind::Webcam,
        codec: "video/H264".into(),
        clock_rate: 90000,
        rtp_parameters: RtpParameters {
            codecs: vec![RtpCodec {
                mime_type: "video/H264".into(),
                payload_type: 102,
                clock_rate: 90000,
                channels: None,
                parameters,
            }],
            encodings: vec![RtpEncoding {
                ssrc: Some(0x2233_4455),
                rtx: None,
            }],
            header_extensions,
        },
    }
}

fn opus_track(track_id: &str) -> AllocateTrack {
    AllocateTrack {
        recording_id: "r-h264-test".into(),
        track_id: track_id.into(),
        peer_id: "p1".into(),
        kind: TrackKind::Mic,
        codec: "audio/opus".into(),
        clock_rate: 48000,
        rtp_parameters: RtpParameters {
            codecs: vec![RtpCodec {
                mime_type: "audio/opus".into(),
                payload_type: 100,
                clock_rate: 48000,
                channels: Some(2),
                parameters: Default::default(),
            }],
            encodings: vec![RtpEncoding {
                ssrc: Some(0x3344_5566),
                rtx: None,
            }],
            header_extensions: vec![],
        },
    }
}

fn run_sender(desc: &str) {
    let pipeline = gst::parse::launch(desc).expect("sender pipeline");
    pipeline.set_state(gst::State::Playing).unwrap();
    let bus = pipeline.bus().unwrap();
    let msg = bus.timed_pop_filtered(
        gst::ClockTime::from_seconds(30),
        &[gst::MessageType::Eos, gst::MessageType::Error],
    );
    let _ = pipeline.set_state(gst::State::Null);
    if let Some(gst::MessageView::Error(e)) = msg.as_ref().map(|m| m.view()) {
        panic!("sender error: {} ({:?})", e.error(), e.debug());
    }
}

/// `videotestsrc → x264enc → rtph264pay (in-band SPS/PPS) → udpsink`
fn send_h264(port: u16, frames: i32, width: u32, height: u32, profile: &str) {
    run_sender(&format!(
        "videotestsrc num-buffers={frames} pattern=ball ! video/x-raw,width={width},height={height},framerate=30/1 \
         ! x264enc tune=zerolatency byte-stream=true key-int-max=15 \
         ! video/x-h264,profile={profile} \
         ! rtph264pay pt=102 ssrc=573785173 mtu=1200 config-interval=1 aggregate-mode=zero-latency \
         ! udpsink host=127.0.0.1 port={port} sync=true"
    ));
}

fn send_opus(port: u16, buffers: i32) {
    run_sender(&format!(
        "audiotestsrc num-buffers={buffers} samplesperbuffer=960 wave=sine freq=440 \
         ! audio/x-raw,rate=48000,channels=2 ! opusenc bitrate=64000 \
         ! rtpopuspay pt=100 ssrc=860116326 mtu=1200 \
         ! udpsink host=127.0.0.1 port={port} sync=true"
    ));
}

/// Decoded frames and distinct (width, height) caps seen through `matroskademux ! h264parse ! avdec_h264`.
fn decode_h264_webm(path: &Path) -> (u64, Vec<(i32, i32)>) {
    let pipeline = gst::parse::launch(&format!(
        "filesrc location=\"{}\" ! matroskademux ! h264parse ! avdec_h264 ! fakesink name=sink",
        path.display()
    ))
    .expect("h264 probe pipeline");
    let sink = pipeline
        .downcast_ref::<gst::Bin>()
        .unwrap()
        .by_name("sink")
        .unwrap();
    let frames = Arc::new(Mutex::new(0u64));
    let sizes: Arc<Mutex<Vec<(i32, i32)>>> = Arc::new(Mutex::new(Vec::new()));
    {
        let frames = frames.clone();
        let sizes = sizes.clone();
        sink.static_pad("sink")
            .unwrap()
            .add_probe(gst::PadProbeType::BUFFER, move |pad, _| {
                *frames.lock().unwrap() += 1;
                if let Some(caps) = pad.current_caps() {
                    if let Some(s) = caps.structure(0) {
                        if let (Ok(w), Ok(h)) = (s.get::<i32>("width"), s.get::<i32>("height")) {
                            let mut list = sizes.lock().unwrap();
                            if list.last().copied() != Some((w, h)) {
                                list.push((w, h));
                            }
                        }
                    }
                }
                gst::PadProbeReturn::Ok
            });
    }
    pipeline.set_state(gst::State::Playing).unwrap();
    let bus = pipeline.bus().unwrap();
    let msg = bus.timed_pop_filtered(
        gst::ClockTime::from_seconds(30),
        &[gst::MessageType::Eos, gst::MessageType::Error],
    );
    let _ = pipeline.set_state(gst::State::Null);
    if let Some(gst::MessageView::Error(e)) = msg.as_ref().map(|m| m.view()) {
        panic!("h264 probe error: {} ({:?})", e.error(), e.debug());
    }
    let count = *frames.lock().unwrap();
    let seen = sizes.lock().unwrap().clone();
    (count, seen)
}

/// Counts decoded video frames and audio buffers in an MP4/M4A file via `qtdemux`.
fn decode_mp4_streams(path: &Path) -> (u64, u64) {
    let pipeline = gst::Pipeline::with_name("mp4-verify");
    let src = gst::ElementFactory::make("filesrc")
        .property("location", path.to_string_lossy().to_string())
        .build()
        .unwrap();
    let demux = gst::ElementFactory::make("qtdemux").build().unwrap();
    pipeline.add_many([&src, &demux]).unwrap();
    src.link(&demux).unwrap();

    let video_frames = Arc::new(Mutex::new(0u64));
    let audio_bufs = Arc::new(Mutex::new(0u64));
    let pipe_w = pipeline.downgrade();
    let vf = video_frames.clone();
    let ab = audio_bufs.clone();
    demux.connect_pad_added(move |_, pad| {
        let Some(pipeline) = pipe_w.upgrade() else {
            return;
        };
        let name = pad.name();
        if name.starts_with("video_") {
            // A queue per demux branch is required so one branch's preroll cannot block qtdemux's
            // single streaming thread from feeding the other branch.
            let queue = gst::ElementFactory::make("queue").build().unwrap();
            let parse = gst::ElementFactory::make("h264parse").build().unwrap();
            let dec = gst::ElementFactory::make("avdec_h264").build().unwrap();
            let sink = gst::ElementFactory::make("fakesink")
                .property("sync", false)
                .build()
                .unwrap();
            let vf = vf.clone();
            sink.static_pad("sink")
                .unwrap()
                .add_probe(gst::PadProbeType::BUFFER, move |_, _| {
                    *vf.lock().unwrap() += 1;
                    gst::PadProbeReturn::Ok
                });
            pipeline.add_many([&queue, &parse, &dec, &sink]).unwrap();
            gst::Element::link_many([&queue, &parse, &dec, &sink]).unwrap();
            for e in [&sink, &dec, &parse, &queue] {
                e.sync_state_with_parent().unwrap();
            }
            pad.link(&queue.static_pad("sink").unwrap()).unwrap();
        } else if name.starts_with("audio_") {
            let queue = gst::ElementFactory::make("queue").build().unwrap();
            let parse = gst::ElementFactory::make("aacparse").build().unwrap();
            let dec = gst::ElementFactory::make("avdec_aac").build().unwrap();
            let sink = gst::ElementFactory::make("fakesink")
                .property("sync", false)
                .build()
                .unwrap();
            let ab = ab.clone();
            sink.static_pad("sink")
                .unwrap()
                .add_probe(gst::PadProbeType::BUFFER, move |_, _| {
                    *ab.lock().unwrap() += 1;
                    gst::PadProbeReturn::Ok
                });
            pipeline.add_many([&queue, &parse, &dec, &sink]).unwrap();
            gst::Element::link_many([&queue, &parse, &dec, &sink]).unwrap();
            for e in [&sink, &dec, &parse, &queue] {
                e.sync_state_with_parent().unwrap();
            }
            pad.link(&queue.static_pad("sink").unwrap()).unwrap();
        }
    });

    pipeline.set_state(gst::State::Playing).unwrap();
    let bus = pipeline.bus().unwrap();
    let msg = bus.timed_pop_filtered(
        gst::ClockTime::from_seconds(30),
        &[gst::MessageType::Eos, gst::MessageType::Error],
    );
    let _ = pipeline.set_state(gst::State::Null);
    match msg.as_ref().map(|m| m.view()) {
        Some(gst::MessageView::Eos(_)) => {}
        Some(gst::MessageView::Error(e)) => {
            panic!("mp4 verify error: {} ({:?})", e.error(), e.debug())
        }
        _ => panic!("mp4 verify timed out for {}", path.display()),
    }
    let v = *video_frames.lock().unwrap();
    let a = *audio_bufs.lock().unwrap();
    (v, a)
}

fn test_policy() -> Policy {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../policies");
    Policy::load(&dir, "auto").expect("auto policy")
}

fn test_compose_options() -> ComposeOptions {
    ComposeOptions {
        width: 640,
        height: 360,
        fps: 30,
        video_kbps: 800,
        audio_kbps: 96,
        font: PathBuf::from(crate::config::DEFAULT_FONT),
        icon_font: PathBuf::from(crate::config::DEFAULT_ICON_FONT),
        brand: "Test".into(),
        hold: None,
    }
}

fn write_test_spool(
    dir: &Path,
    recording_id: &str,
    tracks: Vec<TrackManifest>,
    extra_events: &[serde_json::Value],
    duration_ms: u64,
) {
    let mut lines = vec![
        serde_json::json!({ "t": 0, "at": 1_700_000_000_000u64, "type": "recording.started", "recordingId": recording_id }),
        serde_json::json!({ "t": 0, "at": 1_700_000_000_000u64, "type": "peer.joined", "peerId": "p1", "userId": "u1", "name": "Alice" }),
    ];
    for t in &tracks {
        lines.push(serde_json::json!({
            "t": 0, "at": 1_700_000_000_000u64, "type": "track.allocated",
            "trackId": t.track_id, "peerId": t.peer_id, "kind": t.kind, "codec": t.codec, "file": t.file
        }));
        lines.push(serde_json::json!({
            "t": 0, "at": 1_700_000_000_000u64, "type": "track.started", "trackId": t.track_id
        }));
    }
    lines.extend(extra_events.iter().cloned());
    lines.push(serde_json::json!({
        "t": duration_ms, "at": 1_700_000_000_000u64 + duration_ms, "type": "recording.stopped", "reason": "user"
    }));
    let events_text = lines
        .iter()
        .map(|v| serde_json::to_string(v).unwrap())
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    std::fs::write(dir.join("events.jsonl"), events_text).unwrap();

    let manifest = Manifest {
        version: 1,
        recording_id: recording_id.into(),
        prefix: Some(recording_id.into()),
        scope_id: Some("room-1".into()),
        call_id: None,
        account_id: Some("acc-1".into()),
        session_id: None,
        metadata: None,
        recorder_id: "rec-test".into(),
        started_at: 1_700_000_000_000,
        title: Some("H264 test".into()),
        started_by_name: Some("Alice".into()),
        stopped_at: 1_700_000_000_000 + duration_ms,
        stop_reason: StopReason::User,
        duration_ms,
        policy: ManifestPolicy {
            name: "auto".into(),
            version: 1,
        },
        peers: vec![PeerInfo {
            peer_id: "p1".into(),
            user_id: "u1".into(),
            name: Some("Alice".into()),
            picture: None,
            user_type: None,
        }],
        tracks,
        composite: None,
        thumbnail: None,
        audio_mix: None,
    };
    std::fs::write(
        dir.join("manifest.json"),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
}

fn track_manifest_from(
    track: &AllocateTrack,
    rel_file: &str,
    abs_file: &Path,
    pipeline: &TrackPipeline,
) -> TrackManifest {
    let s = pipeline.stats.lock().unwrap();
    let bytes = std::fs::metadata(abs_file).map(|m| m.len()).unwrap_or(0);
    TrackManifest {
        track_id: track.track_id.clone(),
        peer_id: track.peer_id.clone(),
        kind: track.kind,
        codec: track.codec.clone(),
        clock_rate: track.clock_rate,
        file: rel_file.into(),
        start_t: s.first_frame_t.or(s.start_t).unwrap_or(0),
        end_t: s.end_t,
        bytes,
        first_rtp_ts: s.first_rtp_ts.unwrap_or(0),
        sender_reports: s.sender_reports.clone(),
        packets: s.packets,
        packets_lost: s.packets_lost,
        gaps: s.gaps.clone(),
    }
}

/// Inserts a one-byte RFC 8285 RTP header extension (`id`, 1-byte `value`) into an RTP packet.
fn inject_rtp_cvo_extension(pkt: &[u8], id: u8, value: u8) -> Vec<u8> {
    assert!(pkt.len() >= 12);
    let csrc_len = 4 * (pkt[0] & 0x0F) as usize;
    let hdr_end = 12 + csrc_len;
    assert!(pkt[0] & 0x10 == 0, "packet already has an extension");
    let mut out = Vec::with_capacity(pkt.len() + 8);
    out.extend_from_slice(&pkt[..hdr_end]);
    out[0] |= 0x10; // X bit
    out.extend_from_slice(&[0xBE, 0xDE, 0x00, 0x01, (id << 4), value, 0x00, 0x00]);
    out.extend_from_slice(&pkt[hdr_end..]);
    out
}

#[test]
fn synthetic_h264_stream_becomes_a_playable_webm_and_composes() {
    let _serial = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    gst::init().unwrap();
    let dir = std::env::temp_dir().join(format!("recorder-h264-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(dir.join("tracks/p1")).unwrap();
    let rel = "tracks/p1/t1.webm";
    let file = dir.join(rel);
    let (rtp_port, rtcp_port) = free_port_pair();
    let track = h264_track("t1", "42e01f", None);
    let events: Arc<Mutex<Vec<PipelineEvent>>> = Arc::new(Mutex::new(Vec::new()));
    let sink_events = events.clone();
    let pipeline = TrackPipeline::start(TrackPipelineOptions {
        track: &track,
        rtp_port,
        rtcp_port,
        bind_ip: "127.0.0.1",
        file: &file,
        jitter_buffer_ms: 200,
        started: Instant::now(),
        on_event: Box::new(move |e| sink_events.lock().unwrap().push(e)),
    })
    .expect("track pipeline");
    pipeline.connect_rtcp("127.0.0.1", rtcp_port);

    send_h264(rtp_port, 60, 320, 180, "constrained-baseline");
    pipeline.mark_stopping();
    std::thread::sleep(Duration::from_millis(600));
    pipeline.stop(Duration::from_secs(5));

    let stats = pipeline.stats.lock().unwrap();
    assert!(stats.packets >= 60, "packets: {}", stats.packets);
    assert_eq!(stats.packets_lost, 0, "loss: {:?}", stats.gaps);
    assert!(
        stats.frames_written >= 58,
        "frames: {}",
        stats.frames_written
    );
    assert!(
        stats.keyframes_in >= 3,
        "keyframes_in: {}",
        stats.keyframes_in
    );
    assert!(stats.first_rtp_ts.is_some());
    assert!(stats.first_frame_t.is_some());
    assert!(stats.start_t.is_some() && stats.end_t > stats.start_t.unwrap());
    assert!(stats.bytes > 0);
    let duration_ms = stats.end_t.max(2000);
    drop(stats);

    assert!(
        !events
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, PipelineEvent::Error(_))),
        "no pipeline errors"
    );

    let (frames, sizes) = decode_h264_webm(&file);
    assert!(frames >= 58, "decoded h264 frames: {frames}");
    assert_eq!(sizes, vec![(320, 180)]);

    let tm = track_manifest_from(&track, rel, &file, &pipeline);
    write_test_spool(&dir, "r-h264-basic", vec![tm], &[], duration_ms);
    let composed = compose(&dir, &test_policy(), &test_compose_options()).expect("compose h264");
    assert!(std::fs::metadata(&composed.composite).unwrap().len() > 10_000);
    assert!(std::fs::metadata(&composed.thumbnail).unwrap().len() > 1_000);
    let (mp4_video, _) = decode_mp4_streams(&composed.composite);
    assert!(mp4_video >= 50, "composed mp4 frames: {mp4_video}");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn h264_late_keyframe_waits_for_first_sps_pps_idr() {
    let _serial = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    gst::init().unwrap();
    let dir = std::env::temp_dir().join(format!("recorder-h264-late-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(dir.join("tracks/p1")).unwrap();
    let rel = "tracks/p1/t1.webm";
    let file = dir.join(rel);
    let (rtp_port, rtcp_port) = free_port_pair();
    let track = h264_track("t1", "42e01f", None);
    let events: Arc<Mutex<Vec<PipelineEvent>>> = Arc::new(Mutex::new(Vec::new()));
    let sink_events = events.clone();
    let pipeline = TrackPipeline::start(TrackPipelineOptions {
        track: &track,
        rtp_port,
        rtcp_port,
        bind_ip: "127.0.0.1",
        file: &file,
        jitter_buffer_ms: 200,
        started: Instant::now(),
        on_event: Box::new(move |e| sink_events.lock().unwrap().push(e)),
    })
    .expect("track pipeline");
    pipeline.connect_rtcp("127.0.0.1", rtcp_port);

    // Drop the initial keyframe (first RTP timestamp) so the recorder joins mid-GOP on pure P-frames
    // with no SPS/PPS until frame 30's IDR arrives (~1 s later).
    let sender = gst::parse::launch(&format!(
        "videotestsrc num-buffers=75 pattern=ball ! video/x-raw,width=320,height=180,framerate=30/1 \
         ! x264enc tune=zerolatency byte-stream=true key-int-max=30 option-string=\"scenecut=0:min-keyint=30\" \
         ! video/x-h264,profile=constrained-baseline \
         ! rtph264pay pt=102 ssrc=573785173 mtu=1200 config-interval=-1 name=pay \
         ! udpsink host=127.0.0.1 port={rtp_port} sync=true"
    ))
    .expect("late-kf sender");
    let pay = sender
        .downcast_ref::<gst::Bin>()
        .unwrap()
        .by_name("pay")
        .unwrap();
    let first_ts: Arc<Mutex<Option<u32>>> = Arc::new(Mutex::new(None));
    pay.static_pad("src")
        .unwrap()
        .add_probe(gst::PadProbeType::BUFFER, move |_, info| {
            let Some(buf) = info.buffer() else {
                return gst::PadProbeReturn::Ok;
            };
            let Ok(map) = buf.map_readable() else {
                return gst::PadProbeReturn::Ok;
            };
            let d = map.as_slice();
            if d.len() >= 12 {
                let ts = u32::from_be_bytes([d[4], d[5], d[6], d[7]]);
                let mut first = first_ts.lock().unwrap();
                let initial = *first.get_or_insert(ts);
                if ts == initial {
                    return gst::PadProbeReturn::Drop;
                }
            }
            gst::PadProbeReturn::Ok
        });
    sender.set_state(gst::State::Playing).unwrap();
    let bus = sender.bus().unwrap();
    let msg = bus.timed_pop_filtered(
        gst::ClockTime::from_seconds(30),
        &[gst::MessageType::Eos, gst::MessageType::Error],
    );
    let _ = sender.set_state(gst::State::Null);
    if let Some(gst::MessageView::Error(e)) = msg.as_ref().map(|m| m.view()) {
        panic!("sender error: {}", e.error());
    }

    pipeline.mark_stopping();
    std::thread::sleep(Duration::from_millis(600));
    pipeline.stop(Duration::from_secs(5));

    let stats = pipeline.stats.lock().unwrap();
    assert!(
        stats.frames_written >= 40 && stats.frames_written <= 50,
        "expected ~45 frames after skipping first 30-frame GOP, got {}",
        stats.frames_written
    );
    assert!(
        stats.first_frame_t.unwrap() >= stats.start_t.unwrap() + 700,
        "first_frame_t {:?} should wait for the late keyframe after start_t {:?}",
        stats.first_frame_t,
        stats.start_t
    );
    assert!(
        stats.keyframes_in >= 2,
        "keyframes_in: {}",
        stats.keyframes_in
    );
    let expected = stats.frames_written;
    let duration_ms = stats.end_t.max(2500);
    drop(stats);

    assert!(
        !events
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, PipelineEvent::Error(_))),
        "no pipeline errors"
    );

    let (decoded, _) = decode_h264_webm(&file);
    assert_eq!(decoded, expected, "every written frame must decode");

    let tm = track_manifest_from(&track, rel, &file, &pipeline);
    write_test_spool(&dir, "r-h264-late", vec![tm], &[], duration_ms);
    let composed = compose(&dir, &test_policy(), &test_compose_options()).expect("compose late kf");
    let (mp4_video, _) = decode_mp4_streams(&composed.composite);
    assert!(mp4_video >= 40, "composed mp4 frames: {mp4_video}");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn h264_mid_recording_resolution_change_captures_and_composes() {
    let _serial = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    gst::init().unwrap();
    let dir = std::env::temp_dir().join(format!("recorder-h264-res-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(dir.join("tracks/p1")).unwrap();
    let rel = "tracks/p1/t1.webm";
    let file = dir.join(rel);
    let (rtp_port, rtcp_port) = free_port_pair();
    let track = h264_track("t1", "42e01f", None);
    let events: Arc<Mutex<Vec<PipelineEvent>>> = Arc::new(Mutex::new(Vec::new()));
    let sink_events = events.clone();
    let pipeline = TrackPipeline::start(TrackPipelineOptions {
        track: &track,
        rtp_port,
        rtcp_port,
        bind_ip: "127.0.0.1",
        file: &file,
        jitter_buffer_ms: 200,
        started: Instant::now(),
        on_event: Box::new(move |e| sink_events.lock().unwrap().push(e)),
    })
    .expect("track pipeline");
    pipeline.connect_rtcp("127.0.0.1", rtcp_port);

    // 320x180 <-> 640x360 on the same SSRC, like simulcast layer switches. Phones label their small pictures bt601
    // and their large ones bt709, which matroskamux refuses only some of the times, hence nine switches.
    let layers = [(320, 180, "bt601"), (640, 360, "bt709")];
    let segments: Vec<_> = layers.iter().cycle().take(10).collect();
    let sources: String = segments
        .iter()
        .map(|(width, height, colorimetry)| {
            format!(
                "videotestsrc num-buffers=10 pattern=ball \
                 ! video/x-raw,width={width},height={height},framerate=30/1,colorimetry={colorimetry} \
                 ! x264enc tune=zerolatency byte-stream=true key-int-max=15 \
                 ! video/x-h264,profile=constrained-baseline ! c. "
            )
        })
        .collect();
    run_sender(&format!(
        "concat name=c ! rtph264pay pt=102 ssrc=573785173 mtu=1200 config-interval=-1 \
         ! udpsink host=127.0.0.1 port={rtp_port} sync=true {sources}"
    ));
    pipeline.mark_stopping();
    std::thread::sleep(Duration::from_millis(600));
    pipeline.stop(Duration::from_secs(5));

    assert!(
        !events
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, PipelineEvent::Error(_))),
        "no pipeline errors on resolution change"
    );

    let (decoded, sizes) = decode_h264_webm(&file);
    assert!(
        decoded >= 95,
        "decoded across resolution switches: {decoded}"
    );
    let sent: Vec<_> = segments.iter().map(|(w, h, _)| (*w, *h)).collect();
    assert_eq!(sizes, sent, "every resolution must decode cleanly");

    let duration_ms = pipeline.stats.lock().unwrap().end_t.max(2000);
    let tm = track_manifest_from(&track, rel, &file, &pipeline);
    write_test_spool(&dir, "r-h264-res", vec![tm], &[], duration_ms);
    let composed =
        compose(&dir, &test_policy(), &test_compose_options()).expect("compose resolution switch");
    let (mp4_video, _) = decode_mp4_streams(&composed.composite);
    assert!(mp4_video >= 80, "composed mp4 frames: {mp4_video}");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn h264_portrait_rotation_header_extension_captures_and_composes() {
    let _serial = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    gst::init().unwrap();
    let dir = std::env::temp_dir().join(format!("recorder-h264-cvo-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(dir.join("tracks/p1")).unwrap();
    let rel = "tracks/p1/t1.webm";
    let file = dir.join(rel);
    let (rtp_port, rtcp_port) = free_port_pair();
    let track = h264_track("t1", "42e01f", Some(13));
    let events: Arc<Mutex<Vec<PipelineEvent>>> = Arc::new(Mutex::new(Vec::new()));
    let sink_events = events.clone();
    let pipeline = TrackPipeline::start(TrackPipelineOptions {
        track: &track,
        rtp_port,
        rtcp_port,
        bind_ip: "127.0.0.1",
        file: &file,
        jitter_buffer_ms: 200,
        started: Instant::now(),
        on_event: Box::new(move |e| sink_events.lock().unwrap().push(e)),
    })
    .expect("track pipeline");
    pipeline.connect_rtcp("127.0.0.1", rtcp_port);

    // Send 60 frames with `urn:3gpp:video-orientation` (id=13): 90 deg for the first second, then 270 deg.
    let sender = gst::parse::launch(&format!(
        "videotestsrc num-buffers=60 pattern=ball ! video/x-raw,width=320,height=180,framerate=30/1 \
         ! x264enc tune=zerolatency byte-stream=true key-int-max=15 \
         ! video/x-h264,profile=constrained-baseline \
         ! rtph264pay pt=102 ssrc=573785173 mtu=1200 config-interval=1 name=pay \
         ! udpsink host=127.0.0.1 port={rtp_port} sync=true"
    ))
    .expect("cvo sender");
    let pay = sender
        .downcast_ref::<gst::Bin>()
        .unwrap()
        .by_name("pay")
        .unwrap();
    let first_ts: Arc<Mutex<Option<u32>>> = Arc::new(Mutex::new(None));
    pay.static_pad("src")
        .unwrap()
        .add_probe(gst::PadProbeType::BUFFER, move |_, info| {
            let Some(buf) = info.buffer_mut() else {
                return gst::PadProbeReturn::Ok;
            };
            let new_bytes = {
                let Ok(map) = buf.map_readable() else {
                    return gst::PadProbeReturn::Ok;
                };
                let d = map.as_slice();
                if d.len() < 12 {
                    return gst::PadProbeReturn::Ok;
                }
                let ts = u32::from_be_bytes([d[4], d[5], d[6], d[7]]);
                let base = *first_ts.lock().unwrap().get_or_insert(ts);
                // 90 deg (0x01) for the first second (90_000 ticks), then 270 deg (0x03).
                let cvo = if ts.wrapping_sub(base) < 90_000 {
                    0x01
                } else {
                    0x03
                };
                inject_rtp_cvo_extension(d, 13, cvo)
            };
            let pts = buf.pts();
            let dts = buf.dts();
            let dur = buf.duration();
            let mut replacement = gst::Buffer::from_mut_slice(new_bytes);
            {
                let r = replacement.get_mut().unwrap();
                r.set_pts(pts);
                r.set_dts(dts);
                r.set_duration(dur);
            }
            info.data = Some(gst::PadProbeData::Buffer(replacement));
            gst::PadProbeReturn::Ok
        });
    sender.set_state(gst::State::Playing).unwrap();
    let bus = sender.bus().unwrap();
    let msg = bus.timed_pop_filtered(
        gst::ClockTime::from_seconds(30),
        &[gst::MessageType::Eos, gst::MessageType::Error],
    );
    let _ = sender.set_state(gst::State::Null);
    if let Some(gst::MessageView::Error(e)) = msg.as_ref().map(|m| m.view()) {
        panic!("sender error: {}", e.error());
    }

    pipeline.mark_stopping();
    std::thread::sleep(Duration::from_millis(600));
    pipeline.stop(Duration::from_secs(5));

    let mut orientation_events = Vec::new();
    let mut rotations = Vec::new();
    for ev in events.lock().unwrap().iter() {
        match ev {
            PipelineEvent::Error(msg) => panic!("unexpected pipeline error: {msg}"),
            PipelineEvent::Orientation { t, rotation, flip } => {
                rotations.push((*rotation, *flip));
                orientation_events.push(serde_json::json!({
                    "t": t, "at": 1_700_000_000_000u64 + t,
                    "type": "recorder.orientation", "trackId": "t1",
                    "rotation": rotation, "flip": flip
                }));
            }
            PipelineEvent::Gap { .. } => {}
        }
    }
    assert_eq!(rotations, vec![(90, false), (270, false)]);

    let duration_ms = pipeline.stats.lock().unwrap().end_t.max(2000);
    let tm = track_manifest_from(&track, rel, &file, &pipeline);
    write_test_spool(
        &dir,
        "r-h264-cvo",
        vec![tm],
        &orientation_events,
        duration_ms,
    );
    let composed =
        compose(&dir, &test_policy(), &test_compose_options()).expect("compose rotated h264");
    let (mp4_video, _) = decode_mp4_streams(&composed.composite);
    assert!(mp4_video >= 50, "composed rotated mp4 frames: {mp4_video}");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn h264_high_profile_video_and_opus_audio_compose_end_to_end() {
    let _serial = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    gst::init().unwrap();
    let dir = std::env::temp_dir().join(format!("recorder-h264-av-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(dir.join("tracks/p1")).unwrap();
    let v_rel = "tracks/p1/v1.webm";
    let a_rel = "tracks/p1/a1.webm";
    let v_file = dir.join(v_rel);
    let a_file = dir.join(a_rel);
    let (v_rtp, v_rtcp) = free_port_pair();
    let (a_rtp, a_rtcp) = {
        let mut pair = free_port_pair();
        while pair.0 == v_rtp {
            pair = (v_rtp + 2, v_rtp + 3);
        }
        pair
    };

    let v_track = h264_track("v1", "640032", None);
    let a_track = opus_track("a1");
    let started = Instant::now();
    let errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let v_errors = errors.clone();
    let a_errors = errors.clone();

    let v_pipe = TrackPipeline::start(TrackPipelineOptions {
        track: &v_track,
        rtp_port: v_rtp,
        rtcp_port: v_rtcp,
        bind_ip: "127.0.0.1",
        file: &v_file,
        jitter_buffer_ms: 200,
        started,
        on_event: Box::new(move |e| {
            if let PipelineEvent::Error(m) = e {
                v_errors.lock().unwrap().push(m);
            }
        }),
    })
    .expect("video pipeline");
    v_pipe.connect_rtcp("127.0.0.1", v_rtcp);

    let a_pipe = TrackPipeline::start(TrackPipelineOptions {
        track: &a_track,
        rtp_port: a_rtp,
        rtcp_port: a_rtcp,
        bind_ip: "127.0.0.1",
        file: &a_file,
        jitter_buffer_ms: 200,
        started,
        on_event: Box::new(move |e| {
            if let PipelineEvent::Error(m) = e {
                a_errors.lock().unwrap().push(m);
            }
        }),
    })
    .expect("audio pipeline");
    a_pipe.connect_rtcp("127.0.0.1", a_rtcp);

    let audio_thread = std::thread::spawn(move || send_opus(a_rtp, 100));
    send_h264(v_rtp, 60, 640, 360, "high");
    audio_thread.join().unwrap();

    v_pipe.mark_stopping();
    a_pipe.mark_stopping();
    std::thread::sleep(Duration::from_millis(600));
    v_pipe.stop(Duration::from_secs(5));
    a_pipe.stop(Duration::from_secs(5));

    assert!(
        errors.lock().unwrap().is_empty(),
        "errors: {:?}",
        *errors.lock().unwrap()
    );
    let (v_decoded, sizes) = decode_h264_webm(&v_file);
    assert!(v_decoded >= 58, "decoded high-profile h264: {v_decoded}");
    assert_eq!(sizes, vec![(640, 360)]);

    let v_tm = track_manifest_from(&v_track, v_rel, &v_file, &v_pipe);
    let a_tm = track_manifest_from(&a_track, a_rel, &a_file, &a_pipe);
    assert!(a_tm.bytes > 1_000, "opus webm bytes: {}", a_tm.bytes);
    let duration_ms = v_tm.end_t.max(a_tm.end_t).max(2000);
    let speaker = [serde_json::json!({
        "t": 100, "at": 1_700_000_000_100u64, "type": "speaker.changed", "peerId": "p1"
    })];
    write_test_spool(&dir, "r-h264-av", vec![v_tm, a_tm], &speaker, duration_ms);

    let composed = compose(&dir, &test_policy(), &test_compose_options()).expect("compose av");
    let audio_mix = composed.audio_mix.as_ref().expect("audio.m4a produced");
    assert!(std::fs::metadata(&composed.composite).unwrap().len() > 20_000);
    assert!(std::fs::metadata(audio_mix).unwrap().len() > 2_000);
    let thumb_bytes = std::fs::read(&composed.thumbnail).unwrap();
    assert!(
        thumb_bytes.starts_with(&[0xFF, 0xD8]),
        "valid JPEG thumbnail"
    );
    assert!(composed
        .manifest
        .composite
        .as_ref()
        .unwrap()
        .missing
        .is_empty());

    let (mp4_v, mp4_a) = decode_mp4_streams(&composed.composite);
    assert!(mp4_v >= 50, "composite.mp4 video frames: {mp4_v}");
    assert!(mp4_a >= 40, "composite.mp4 audio buffers: {mp4_a}");
    let (_, m4a_a) = decode_mp4_streams(audio_mix);
    assert!(m4a_a >= 40, "audio.m4a audio buffers: {m4a_a}");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn compose_returns_error_on_corrupt_h264_track() {
    let _serial = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    gst::init().unwrap();
    let dir = std::env::temp_dir().join(format!("recorder-corrupt-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(dir.join("tracks/p1")).unwrap();
    let rel = "tracks/p1/bad.webm";
    std::fs::write(dir.join(rel), b"not a valid matroska stream at all").unwrap();
    let tm = TrackManifest {
        track_id: "bad".into(),
        peer_id: "p1".into(),
        kind: TrackKind::Webcam,
        codec: "video/H264".into(),
        clock_rate: 90000,
        file: rel.into(),
        start_t: 0,
        end_t: 2000,
        bytes: 34,
        first_rtp_ts: 0,
        sender_reports: vec![],
        packets: 1,
        packets_lost: 0,
        gaps: vec![],
    };
    write_test_spool(&dir, "r-corrupt", vec![tm], &[], 2000);
    let err = compose(&dir, &test_policy(), &test_compose_options())
        .err()
        .expect("corrupt track must fail compose");
    assert!(!err.to_string().is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn h264_keyframe_detection_covers_single_nal_stapa_and_fua() {
    // Single NAL: IDR (5), non-IDR slice (1), SPS (7)
    assert_eq!(h264_frame_bits(&[0x65, 0x88]), (true, true));
    assert_eq!(h264_frame_bits(&[0x41, 0x9A]), (true, false));
    assert_eq!(h264_frame_bits(&[0x67, 0x42]), (false, false));
    // STAP-A (24): SPS + PPS + IDR
    assert_eq!(
        h264_frame_bits(&[0x78, 0, 2, 0x67, 0x42, 0, 2, 0x68, 0xCE, 0, 2, 0x65, 0x88]),
        (true, true)
    );
    // STAP-A (24): SPS + PPS only (no slice yet)
    assert_eq!(
        h264_frame_bits(&[0x78, 0, 2, 0x67, 0x42, 0, 2, 0x68, 0xCE]),
        (false, false)
    );
    // FU-A (28): IDR start (S=1, type=5), IDR middle (S=0, type=5), P-slice start (S=1, type=1)
    assert_eq!(h264_frame_bits(&[0x7C, 0x85, 0x88]), (true, true));
    assert_eq!(h264_frame_bits(&[0x7C, 0x05, 0x88]), (false, false));
    assert_eq!(h264_frame_bits(&[0x5C, 0x81, 0x9A]), (true, false));
    assert_eq!(h264_frame_bits(&[]), (false, false));
}

#![cfg(feature = "sdk")]
//! Tracing sessions start and stop independently of the layer: in system mode
//! any consumer of `traced` can start one that enables the layer's data
//! source, long after the process' threads recorded their first span. Such a
//! session must still be told which process and thread each track belongs to,
//! or its events end up on tracks that belong to nothing.

use std::{env, fs, time};

use schema::{trace_config, trace_packet};
use tracing_perfetto_sdk_layer as layer;
use tracing_perfetto_sdk_schema as schema;

#[test]
fn a_session_started_later_gets_the_track_descriptors() -> anyhow::Result<()> {
    use prost::Message as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    let early_file = fs::File::create(env::temp_dir().join("late_session_early.pftrace"))?;
    let perfetto_layer = layer::SdkLayer::from_config(trace_config(), Some(early_file)).build()?;
    let subscriber = tracing_subscriber::registry().with(perfetto_layer.clone());
    tracing::subscriber::set_global_default(subscriber)?;

    // This thread describes itself to the only session there is so far.
    drop(tracing::info_span!("before_late_session"));

    // A second session on the same data source, standing in for an external
    // consumer. It is never installed as a subscriber.
    let late_path = env::temp_dir().join("late_session_late.pftrace");
    let late_session =
        layer::SdkLayer::from_config(trace_config(), Some(fs::File::create(&late_path)?))
            .build()?;

    drop(tracing::info_span!("during_late_session"));

    late_session.flush(time::Duration::from_secs(1))?;
    late_session.stop()?;
    perfetto_layer.stop()?;

    let trace = schema::Trace::decode(&*fs::read(&late_path)?)?;
    let mut thread_tracks = Vec::new();
    let mut has_process_track = false;
    let mut event_tracks = Vec::new();
    for packet in &trace.packet {
        match packet.data {
            Some(trace_packet::Data::TrackDescriptor(ref descriptor)) => {
                has_process_track |= descriptor.process.is_some();
                if descriptor.thread.is_some() {
                    thread_tracks.push(descriptor.uuid());
                }
            }
            Some(trace_packet::Data::TrackEvent(ref event)) => {
                event_tracks.push(event.track_uuid());
            }
            _ => {}
        }
    }

    assert!(
        !event_tracks.is_empty(),
        "the late session recorded no events at all"
    );
    assert!(
        has_process_track,
        "the late session has no process track descriptor"
    );
    for track in event_tracks {
        assert!(
            thread_tracks.contains(&track),
            "the late session has an event on track {track} but no thread descriptor for it"
        );
    }

    Ok(())
}

fn trace_config() -> schema::TraceConfig {
    schema::TraceConfig {
        buffers: vec![trace_config::BufferConfig {
            size_kb: Some(1024),
            ..Default::default()
        }],
        data_sources: vec![trace_config::DataSource {
            config: Some(schema::DataSourceConfig {
                name: Some("rust_tracing".into()),
                ..Default::default()
            }),
            ..Default::default()
        }],
        ..Default::default()
    }
}

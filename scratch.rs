use async_nats::jetstream::stream::Config as StreamConfig;
fn test() {
    let _ = StreamConfig {
        allow_msg_schedules: true,
        ..Default::default()
    };
}

use std::{sync::Arc, time::Duration};

use tokio::sync::mpsc;

mod notification_tests;

#[cfg(test)]
#[tokio::test]
async fn workflow_warning_reports_only_the_error_kind() -> crate::tests::TestResult {
    use tracing_subscriber::layer::SubscriberExt as _;

    struct Warnings(tokio::sync::mpsc::UnboundedSender<Vec<(String, String)>>);

    impl<Subscriber: tracing::Subscriber> tracing_subscriber::Layer<Subscriber> for Warnings {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, Subscriber>,
        ) {
            if event.metadata().level() == &tracing::Level::WARN {
                let mut fields = Vec::new();
                event.record(
                    &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                        fields.push((field.name().to_owned(), format!("{value:?}")));
                    },
                );
                self.0.send(fields).unwrap();
            }
        }
    }

    let fixture = crate::tests::Fixture::new(None).await?;
    fixture.pool.close().await;
    let (sender, mut warnings) = tokio::sync::mpsc::unbounded_channel();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(Warnings(sender)));
    let worker = Arc::new(fixture.worker());
    let fields = tokio::select! {
        () = worker.drive_workflows(mpsc::channel(1).1) => return Err("workflow driver stopped".into()),
        warning = tokio::time::timeout(Duration::from_secs(5), warnings.recv()) => warning?.ok_or("missing warning")?,
    };
    assert_eq!(
        fields,
        [
            ("message".into(), "workflow advancement failed".into()),
            ("kind".into(), "\"PoolClosed\"".into()),
        ]
    );
    Ok(())
}

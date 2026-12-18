use crate::models::AlertMessage;
use crate::notify::Notifier;
use anyhow::Result;
use async_trait::async_trait;

#[derive(Debug, Default, Clone)]
pub struct StdoutNotifier;

#[async_trait]
impl Notifier for StdoutNotifier {
    fn name(&self) -> &'static str {
        "stdout"
    }

    async fn send(&self, alert: &AlertMessage) -> Result<()> {
        println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
        println!("[{}] {} ({})", alert.tier, alert.title, alert.rule_id);
        println!("Source: {} ({})", alert.source_name, alert.source_kind);
        if !alert.url.is_empty() {
            println!("Link:   {}", alert.url);
        }
        println!();
        for line in alert.summary.lines() {
            println!("  {line}");
        }
        if alert.sync_context.is_none() && !alert.related_urls.is_empty() {
            println!("\n  Sources:");
            for u in &alert.related_urls {
                println!("    - {u}");
            }
        }
        println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
        Ok(())
    }
}

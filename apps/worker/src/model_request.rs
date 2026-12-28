use oi_kit_provider_types::{conversation::message::Message, model::ModelConfig};
use rmcp::model::Tool;

pub(crate) struct ModelRequest<'a> {
    pub(crate) context_remaining: Option<usize>,
    pub(crate) generation: patina_store::costs::Generation,
    pub(crate) input_estimate: usize,
    pub config: &'a ModelConfig,
    pub instructions: &'a str,
    pub messages: &'a [Message],
    pub tools: &'a [Tool],
}

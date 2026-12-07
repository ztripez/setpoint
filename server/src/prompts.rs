// @locus component: setpoint.server

//! Explicit host registrations for native MCP prompts.

use std::{future::Future, sync::Arc};

use futures::future::BoxFuture;
use rmcp::model::{GetPromptResult, JsonObject, Prompt};

use crate::{Error, Registry};

type Render =
    dyn Fn(JsonObject) -> BoxFuture<'static, Result<GetPromptResult, Error>> + Send + Sync;

#[derive(Clone)]
pub(super) struct RegisteredPrompt {
    pub(super) descriptor: Prompt,
    pub(super) render: Arc<Render>,
}

impl Registry {
    /// Register a named MCP prompt and its renderer for this host.
    ///
    /// The renderer receives the prompt arguments and owns their validation.
    /// Prompts are advertised and rendered through the shared MCP listener.
    /// # Errors
    /// Returns an error for an empty or duplicate prompt name.
    pub fn register_mcp_prompt<F, Fut>(
        &mut self,
        descriptor: Prompt,
        render: F,
    ) -> Result<(), Error>
    where
        F: Fn(JsonObject) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<GetPromptResult, Error>> + Send + 'static,
    {
        if descriptor.name.trim().is_empty() || self.prompts.contains_key(&descriptor.name) {
            return Err(Error::Invalid(format!(
                "empty or duplicate MCP prompt: {}",
                descriptor.name
            )));
        }
        self.prompts.insert(
            descriptor.name.clone(),
            RegisteredPrompt {
                descriptor,
                render: Arc::new(move |arguments| Box::pin(render(arguments))),
            },
        );
        Ok(())
    }
}

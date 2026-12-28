use patina_contracts::ApplicationId;

#[derive(Clone, Copy, Debug)]
pub struct ActorScope<'a> {
    pub application_id: ApplicationId,
    pub tenant_id: &'a str,
    pub actor_id: &'a str,
}

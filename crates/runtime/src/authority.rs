//! Call permissions are independent of the ledger's consumable balances.
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub type Names = BTreeSet<String>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentIdentity {
    catalog: Option<(String, i32)>,
    digest: String,
}

fn same_definition(
    left: Option<&(String, i32)>,
    left_digest: &str,
    right: Option<&(String, i32)>,
    right_digest: &str,
) -> bool {
    match (left, right) {
        (Some(a), Some(b)) => a.0 == b.0,
        _ => left_digest == right_digest,
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Subject {
    Agent {
        catalog: Option<(String, i32)>,
        digest: String,
    },
    Workflow {
        catalog: Option<(String, i32)>,
        digest: String,
    },
    Member {
        team: String,
        session: String,
        // Older bindings were hashed without this field.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent: Option<AgentIdentity>,
    },
    Delegate,
    Gateway,
}

impl Subject {
    #[must_use]
    pub fn into_member(self, team: String, session: String) -> Option<Self> {
        let Self::Agent { catalog, digest } = self else {
            return None;
        };
        Some(Self::Member {
            team,
            session,
            agent: Some(AgentIdentity { catalog, digest }),
        })
    }

    #[must_use]
    pub fn repeats(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Member {
                    team: a,
                    session: x,
                    ..
                },
                Self::Member {
                    team: b,
                    session: y,
                    ..
                },
            ) => a == b && x == y,
            (
                Self::Member {
                    agent: Some(agent), ..
                },
                Self::Agent { catalog, digest },
            )
            | (
                Self::Agent { catalog, digest },
                Self::Member {
                    agent: Some(agent), ..
                },
            ) => same_definition(
                agent.catalog.as_ref(),
                &agent.digest,
                catalog.as_ref(),
                digest,
            ),
            (
                Self::Agent {
                    catalog: a,
                    digest: x,
                },
                Self::Agent {
                    catalog: b,
                    digest: y,
                },
            )
            | (
                Self::Workflow {
                    catalog: a,
                    digest: x,
                },
                Self::Workflow {
                    catalog: b,
                    digest: y,
                },
            ) => same_definition(a.as_ref(), x, b.as_ref(), y),
            (Self::Gateway, _) => false,
            _ => self == other,
        }
    }
}

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Native {
    #[default]
    // Old pinned authorities cannot gain mutation rights on replay.
    #[serde(alias = "read_only")]
    None,
    Full,
}

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Search {
    #[default]
    Off,
    Cached,
    Live,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Right {
    Sandbox,
    Workspace,
    Packages,
    ForwardApproval,
    GatewayWrites,
    Ask,
    Diagnose,
    Delegate,
    Split,
    AmendOwnPlan,
    Network(String),
    Call(String),
    /// API workflows bind each step to its own resolved profile and credential.
    WorkflowAgent {
        node: String,
        digest: [u8; 32],
    },
    Coordinate(String),
    Data(String),
    UserGateway {
        registration: i64,
        write: bool,
        definition: String,
    },
    Gateway {
        registration: i64,
        tool: String,
        write: bool,
        definition: String,
    },
    External {
        server: String,
        connection: Option<String>,
        policy: String,
        write: bool,
    },
}

#[derive(Default, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Permissions {
    pub native: Native,
    pub search: Search,
    /// None admits any domain. An empty set admits none.
    pub domains: Option<Names>,
    pub rights: BTreeSet<Right>,
}

impl Permissions {
    /// Only the registered application gateway accepts either form of consent.
    #[must_use]
    pub fn gateway_write_right(&self) -> Option<Right> {
        [Right::ForwardApproval, Right::GatewayWrites]
            .into_iter()
            .find(|right| self.rights.contains(right))
    }

    #[must_use]
    pub fn intersect(&self, other: &Self) -> Self {
        let domains = match (&self.domains, &other.domains) {
            (Some(a), Some(b)) => Some(a.intersection(b).cloned().collect()),
            (a, b) => a.clone().or_else(|| b.clone()),
        };
        Self {
            native: self.native.min(other.native),
            search: self.search.min(other.search),
            domains,
            rights: self.rights.intersection(&other.rights).cloned().collect(),
        }
    }

    #[must_use]
    pub fn permits(&self, request: &Self) -> bool {
        self.native >= request.native
            && self.search >= request.search
            && request.rights.is_subset(&self.rights)
            && (request.search == Search::Off
                || self.domains.as_ref().is_none_or(|allowed| {
                    request
                        .domains
                        .as_ref()
                        .is_some_and(|d| d.is_subset(allowed))
                }))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Choice {
    Request,
    Definition,
    Parent,
    Profile,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Authority {
    pub subject: Subject,
    pub profile: String,
    pub revision: i32,
    pub permissions: Permissions,
    pub credential: Option<String>,
    pub credential_id: Option<String>,
    pub model: String,
    pub choice: Choice,
    pub tiers: BTreeMap<String, i32>,
    pub destinations: Names,
}

#[derive(Default, Serialize)]
pub struct Restrictions {
    pub model: Option<String>,
    pub destinations: Option<Names>,
    pub permissions: Option<Permissions>,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("requested authority exceeds the call boundary")]
pub struct Exceeded;

impl Authority {
    pub fn digest(&self) -> Result<[u8; 32], serde_json::Error> {
        Ok(Sha256::new()
            .chain_update(b"patina/authority/v1")
            .chain_update(serde_json::to_vec(self)?)
            .finalize()
            .into())
    }

    /// The root's rank table stays fixed even if a target assigns different tiers.
    pub fn child(
        &self,
        mut target: Self,
        available: &Names,
        required: &Permissions,
        request: &Restrictions,
    ) -> Result<Self, Exceeded> {
        let (model, choice) = if let Some(model) = &request.model {
            (model, Choice::Request)
        } else if target.choice == Choice::Definition {
            (&target.model, Choice::Definition)
        } else {
            (&self.model, Choice::Parent)
        };
        if target.credential_id != self.credential_id
            || target.credential != self.credential
            || !available.contains(model)
            || !self.destinations.contains(model)
            || (model != &self.model
                && self
                    .tiers
                    .get(model)
                    .zip(self.tiers.get(&self.model))
                    .is_none_or(|(child, parent)| child > parent))
        {
            return Err(Exceeded);
        }
        target.model = model.clone();
        target.choice = choice;
        target.tiers.clone_from(&self.tiers);
        target
            .destinations
            .retain(|name| self.destinations.contains(name));
        if let Some(set) = &request.destinations {
            if !set.is_subset(&target.destinations) {
                return Err(Exceeded);
            }
            target.destinations.clone_from(set);
        }
        // A run-local grant never crosses an edge, even between identical profiles.
        target.permissions.rights.remove(&Right::AmendOwnPlan);
        target.permissions = self.permissions.intersect(&target.permissions);
        if let Some(p) = &request.permissions {
            if !target.permissions.permits(p) {
                return Err(Exceeded);
            }
            target.permissions = target.permissions.intersect(p);
        }
        if !target.permissions.permits(required) {
            return Err(Exceeded);
        }
        Ok(target)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn subject(id: Option<(&str, i32)>, digest: &str) -> Subject {
        Subject::Agent {
            catalog: id.map(|(name, v)| (name.into(), v)),
            digest: digest.into(),
        }
    }
    fn root() -> Authority {
        Authority {
            subject: subject(None, "agent"),
            profile: "p".into(),
            revision: 1,
            permissions: Permissions::default(),
            credential: Some("apikey:primary".into()),
            credential_id: None,
            model: "sol".into(),
            choice: Choice::Profile,
            tiers: BTreeMap::from([
                ("luna".into(), 1),
                ("sol".into(), 2),
                ("peer".into(), 2),
                ("astra".into(), 3),
            ]),
            destinations: ["luna", "sol", "peer", "astra", "unknown"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
        }
    }

    #[test]
    fn matching_permissions_cannot_transfer_a_plan_owner_grant() {
        let mut parent = root();
        parent
            .permissions
            .rights
            .extend([Right::Split, Right::AmendOwnPlan]);
        let child = parent
            .child(
                parent.clone(),
                &parent.destinations,
                &Permissions::default(),
                &Restrictions::default(),
            )
            .unwrap();
        assert_eq!(child.permissions.rights, BTreeSet::from([Right::Split]));
    }

    #[test]
    fn no_substitution_for_unavailable_unranked_or_higher_models() {
        let mut parent = root();
        let mut target = root();
        target.choice = Choice::Definition;
        target.model = "astra".into();
        let allowed = parent.destinations.clone();
        let request = |name: &str| Restrictions {
            model: Some(name.into()),
            ..Restrictions::default()
        };
        let resolve = |p: &Authority, t: &Authority, r: &Restrictions| {
            p.child(t.clone(), &allowed, &Permissions::default(), r)
        };
        assert_eq!(
            resolve(&parent, &target, &Restrictions::default()),
            Err(Exceeded)
        );
        target.model = "luna".into();
        let child = resolve(&parent, &target, &Restrictions::default()).unwrap();
        assert_eq!(
            (child.model.as_str(), child.choice),
            ("luna", Choice::Definition)
        );
        for name in ["astra", "unknown", "missing"] {
            assert_eq!(resolve(&parent, &target, &request(name)), Err(Exceeded));
        }
        for name in ["sol", "peer"] {
            let child = resolve(&parent, &target, &request(name)).unwrap();
            assert_eq!(
                (child.model.as_str(), child.choice),
                (name, Choice::Request)
            );
        }
        assert_eq!(
            parent.child(
                target.clone(),
                &Names::new(),
                &Permissions::default(),
                &request("peer")
            ),
            Err(Exceeded)
        );
        parent.model = "unknown".into();
        assert_eq!(resolve(&parent, &target, &request("luna")), Err(Exceeded));
        target.choice = Choice::Profile;
        let same = resolve(&parent, &target, &Restrictions::default()).unwrap();
        assert_eq!(
            (same.model.as_str(), same.choice),
            ("unknown", Choice::Parent)
        );
        target.credential = Some("apikey:other".into());
        assert_eq!(
            resolve(&parent, &target, &request("unknown")),
            Err(Exceeded)
        );
    }

    #[test]
    fn descendants_cannot_restore_a_removed_destination_or_reassign_ranks() {
        let p = root();
        let mut t = root();
        t.tiers.insert("astra".into(), 0);
        let req = Restrictions {
            destinations: Some(Names::from(["sol".into(), "astra".into()])),
            ..Restrictions::default()
        };
        let c = p
            .child(t, &p.destinations, &Permissions::default(), &req)
            .unwrap();
        for name in ["peer", "astra"] {
            let r = Restrictions {
                model: Some(name.into()),
                ..Restrictions::default()
            };
            assert_eq!(
                c.child(root(), &p.destinations, &Permissions::default(), &r),
                Err(Exceeded)
            );
        }
        let restore = Restrictions {
            destinations: Some(p.destinations.clone()),
            ..Restrictions::default()
        };
        assert_eq!(
            c.child(root(), &p.destinations, &Permissions::default(), &restore),
            Err(Exceeded)
        );
    }

    #[test]
    fn optional_permissions_intersect_but_mandatory_and_explicit_escalations_fail() {
        let mut profiles = Vec::new();
        for native in [Native::None, Native::Full] {
            for search in [Search::Off, Search::Cached, Search::Live] {
                for domains in [
                    None,
                    Some(Names::new()),
                    Some(Names::from(["example.org".into()])),
                ] {
                    for write in [false, true] {
                        let mut a = root();
                        a.permissions = Permissions {
                            native,
                            search,
                            domains: domains.clone(),
                            rights: [Right::Gateway {
                                registration: 1,
                                tool: "tool".into(),
                                write,
                                definition: "a".into(),
                            }]
                            .into(),
                        };
                        if native != Native::None {
                            a.permissions.rights.extend([
                                Right::Sandbox,
                                Right::Workspace,
                                Right::Network("example.org".into()),
                            ]);
                        }
                        profiles.push(a);
                    }
                }
            }
        }
        for p in &profiles {
            for t in &profiles {
                let child = p
                    .child(
                        t.clone(),
                        &p.destinations,
                        &Permissions::default(),
                        &Restrictions::default(),
                    )
                    .unwrap();
                assert!(
                    p.permissions.permits(&child.permissions)
                        && t.permissions.permits(&child.permissions)
                );
                if !p.permissions.permits(&t.permissions) {
                    assert_eq!(
                        p.child(
                            t.clone(),
                            &p.destinations,
                            &t.permissions,
                            &Restrictions::default()
                        ),
                        Err(Exceeded)
                    );
                    let request = Restrictions {
                        permissions: Some(t.permissions.clone()),
                        ..Restrictions::default()
                    };
                    assert_eq!(
                        p.child(
                            t.clone(),
                            &p.destinations,
                            &Permissions::default(),
                            &request
                        ),
                        Err(Exceeded)
                    );
                }
            }
        }
    }

    #[test]
    fn recurrence_uses_entry_across_revisions_and_digest_for_inline_aliases() {
        let a = subject(Some(("a", 1)), "x");
        let b = subject(Some(("b", 1)), "y");
        assert!(a.repeats(&a));
        assert!(a.repeats(&subject(Some(("a", 2)), "z")));
        assert!(subject(None, "x").repeats(&a));
        assert!(!b.repeats(&a));
        assert!(!Subject::Gateway.repeats(&Subject::Gateway));
        assert!(Subject::Delegate.repeats(&Subject::Delegate));
    }

    #[test]
    fn members_repeat_their_agent_by_entry_or_inline_digest_in_either_direction() {
        let catalog = subject(Some(("a", 1)), "x");
        let inline = subject(None, "x");
        for (agent, other, repeats) in [
            (&catalog, subject(Some(("a", 2)), "z"), true),
            (&catalog, subject(Some(("b", 1)), "x"), false),
            (&catalog, inline.clone(), true),
            (&inline, catalog.clone(), true),
            (&inline, inline.clone(), true),
            (&inline, subject(None, "y"), false),
        ] {
            let member = agent.clone().into_member("t".into(), "s".into()).unwrap();
            assert_eq!(member.repeats(&other), repeats, "{member:?} vs {other:?}");
            assert_eq!(other.repeats(&member), repeats, "{other:?} vs {member:?}");
        }
    }

    #[test]
    fn members_repeat_only_within_the_same_team_and_session() {
        let member = |team: &str, session: &str, digest| {
            subject(None, digest)
                .into_member(team.into(), session.into())
                .unwrap()
        };
        let lead = member("t", "a", "x");
        assert!(lead.repeats(&member("t", "a", "y")));
        assert!(!lead.repeats(&member("t", "b", "x")));
        assert!(!lead.repeats(&member("other", "a", "x")));
    }

    #[test]
    fn legacy_members_keep_their_serialized_bytes_and_only_repeat_members() {
        let json = r#"{"kind":"member","team":"t","session":"s"}"#;
        let member: Subject = serde_json::from_str(json).unwrap();
        assert_eq!(serde_json::to_string(&member).unwrap(), json);
        let agent = subject(None, "x");
        assert!(!member.repeats(&agent));
        assert!(!agent.repeats(&member));
        assert!(member.repeats(&agent.into_member("t".into(), "s".into()).unwrap()));
    }
}

//! Matching for current-alpha OAuth space permissions.
//!
//! A missing collection list must be resolved from the space declaration at
//! authorization time; it does not itself grant writes.

use crate::uri::{SpaceUri, is_valid_did};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpaceOperation<'a> {
    Read,
    ReadSelf,
    ReadSelfCollection(&'a str),
    Create(&'a str),
    Update(&'a str),
    Delete(&'a str),
    ManageCreate,
    ManageUpdate,
    ManageDelete,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpacePermission {
    space_type: String,
    authority: String,
    skey: String,
    collections: Option<Vec<String>>,
    actions: Vec<String>,
    manage: Vec<String>,
}

impl SpacePermission {
    pub fn space_type(&self) -> &str {
        &self.space_type
    }

    pub fn uses_default_collections(&self) -> bool {
        self.collections.is_none()
    }

    /// Parse one scope token. Invalid and unknown parameters reject the grant.
    pub fn parse(token: &str) -> Option<Self> {
        let (head, query) = token.split_once('?').unwrap_or((token, ""));
        let positional = if head == "space" {
            None
        } else {
            Some(
                urlencoding::decode(head.strip_prefix("space:")?)
                    .ok()?
                    .into_owned(),
            )
        };
        let mut space_type = positional;
        let mut authority = None;
        let mut skey = None;
        let mut collections = Vec::new();
        let mut actions = Vec::new();
        let mut manage = Vec::new();

        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            let value = value.into_owned();
            match key.as_ref() {
                "spaceType" if space_type.is_none() => space_type = Some(value),
                "authority" if authority.is_none() => authority = Some(value),
                "skey" if skey.is_none() => skey = Some(value),
                "collection" => collections.push(value),
                "action" => actions.push(value),
                "manage" => manage.push(value),
                _ => return None,
            }
        }

        let space_type = space_type?;
        let authority = authority.unwrap_or_else(|| "self".into());
        let skey = skey.unwrap_or_else(|| "*".into());
        if !(space_type == "*" || SpaceUri::is_valid_nsid(&space_type))
            || !(authority == "*" || authority == "self" || is_valid_did(&authority))
            || !(skey == "*" || SpaceUri::is_valid_skey(&skey))
            || !collections
                .iter()
                .all(|v| v == "*" || SpaceUri::is_valid_nsid(v))
            || !actions.iter().all(|v| {
                matches!(
                    v.as_str(),
                    "read_self" | "read" | "create" | "update" | "delete"
                )
            })
            || !manage
                .iter()
                .all(|v| matches!(v.as_str(), "create" | "update" | "delete"))
        {
            return None;
        }
        if actions.is_empty() {
            actions = ["read", "create", "update", "delete"]
                .into_iter()
                .map(str::to_string)
                .collect();
        }
        Some(Self {
            space_type,
            authority,
            skey,
            collections: (!collections.is_empty()).then_some(collections),
            actions,
            manage,
        })
    }

    /// Check a grant against a space. `default_collections` must be obtained
    /// from the current space declaration, not frozen at token issuance.
    pub fn allows(
        &self,
        space: &SpaceUri,
        user_did: &str,
        operation: SpaceOperation<'_>,
        default_collections: Option<&[String]>,
    ) -> bool {
        let authority = if self.authority == "self" {
            user_did
        } else {
            &self.authority
        };
        if !(self.space_type == "*" || self.space_type == space.space_type)
            || !(authority == "*" || authority == space.authority)
            || !(self.skey == "*" || self.skey == space.skey)
        {
            return false;
        }
        let has_action = |action: &str| self.actions.iter().any(|a| a == action);
        let has_manage = |action: &str| self.manage.iter().any(|a| a == action);
        let allows_collection = |collection: &str| {
            self.collections
                .as_deref()
                .or(default_collections)
                .is_some_and(|values| values.iter().any(|v| v == "*" || v == collection))
        };
        match operation {
            SpaceOperation::Read => has_action("read"),
            SpaceOperation::ReadSelf => has_action("read") || has_action("read_self"),
            SpaceOperation::ReadSelfCollection(collection) => {
                (has_action("read") || has_action("read_self"))
                    && allows_collection(collection)
            }
            SpaceOperation::Create(collection) => {
                has_action("create") && allows_collection(collection)
            }
            SpaceOperation::Update(collection) => {
                has_action("update") && allows_collection(collection)
            }
            SpaceOperation::Delete(collection) => {
                has_action("delete") && allows_collection(collection)
            }
            SpaceOperation::ManageCreate => has_manage("create"),
            SpaceOperation::ManageUpdate => has_manage("update"),
            SpaceOperation::ManageDelete => has_manage("delete"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn space() -> SpaceUri {
        SpaceUri::from_string("at:space/did:plc:owner/com.example.forum/self").unwrap()
    }

    #[test]
    fn reads_and_management_are_distinct() {
        let grant =
            SpacePermission::parse("space:com.example.forum?action=read_self&manage=update")
                .unwrap();
        assert!(grant.allows(&space(), "did:plc:owner", SpaceOperation::ReadSelf, None));
        assert!(!grant.allows(&space(), "did:plc:owner", SpaceOperation::Read, None));
        assert!(grant.allows(
            &space(),
            "did:plc:owner",
            SpaceOperation::ManageUpdate,
            None
        ));
        assert!(!grant.allows(
            &space(),
            "did:plc:owner",
            SpaceOperation::ManageDelete,
            None
        ));
        assert!(!grant.allows(&space(), "did:plc:other", SpaceOperation::ReadSelf, None));
        let read = SpacePermission::parse("space:com.example.forum?action=read").unwrap();
        assert!(read.allows(&space(), "did:plc:owner", SpaceOperation::ReadSelf, None));
    }

    #[test]
    fn writes_use_explicit_or_live_default_collections() {
        let grant =
            SpacePermission::parse("space?spaceType=com.example.forum&action=create").unwrap();
        let collection = "com.example.post";
        assert!(!grant.allows(
            &space(),
            "did:plc:owner",
            SpaceOperation::Create(collection),
            None
        ));
        let defaults = vec![collection.to_string()];
        assert!(grant.allows(
            &space(),
            "did:plc:owner",
            SpaceOperation::Create(collection),
            Some(&defaults)
        ));
        assert!(!grant.allows(
            &space(),
            "did:plc:owner",
            SpaceOperation::Update(collection),
            Some(&defaults)
        ));
        let explicit =
            SpacePermission::parse("space:com.example.forum?collection=com.example.other").unwrap();
        assert!(!explicit.allows(
            &space(),
            "did:plc:owner",
            SpaceOperation::Create(collection),
            Some(&defaults)
        ));
    }

    #[test]
    fn rejects_invalid_or_ambiguous_grants() {
        for token in [
            "repo:com.example.forum",
            "space",
            "space:com.example.forum?spaceType=com.example.forum",
            "space:com.example.forum?authority=*&authority=self",
            "space:com.example.forum?action=bogus",
            "space:com.example.forum?collection=bad",
            "space:com.example.forum?skey=a%2Fb",
            "space:com.example.forum?unknown=value",
        ] {
            assert!(SpacePermission::parse(token).is_none(), "{token}");
        }
        let wildcard = SpacePermission::parse("space:*?authority=*&skey=*&collection=*").unwrap();
        assert!(wildcard.allows(
            &space(),
            "did:plc:other",
            SpaceOperation::Delete("com.example.post"),
            None
        ));
    }
}

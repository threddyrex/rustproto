//! space utilities

mod credential_signature;
mod lthash;
mod meta_archive;
mod repo_archive;
mod repo_state;

pub use credential_signature::{
    create_space_sig, create_space_sig_headers, credential_components, is_p256_did_key, p256_did_key,
    parse_p256_did_key, space_credential_from_authorization, verify_credential_sig,
    verify_credential_sig_for_audience, SpaceSig, SpaceSigHeaders, VerifiedSpaceSig, SPACE_AUDIENCE_HEADER,
    SPACE_CREDENTIAL_AUTH_SCHEME, SPACE_SIGNATURE_ALG, SPACE_SIGNATURE_LABEL, SPACE_SIGNATURE_TAG,
};
pub use lthash::{format_record_element, LtHash, LTHASH_STATE_BYTES};
pub use meta_archive::{
    read_space_meta_star, write_space_meta_star, PolicyStateEntry, SpaceMetaArchive, SpaceMetaWriter,
    SPACE_META_STAR_LIMITS, SPACE_META_STAR_TYPE, SPACE_META_VERSION,
};
pub use repo_archive::{
    parse_record_path, read_repo_star, serialize_record, write_repo_star, RepoStarReader, SerializedRecord,
    VerifiedRecord, COMMIT_VERSION, MAX_RECORD_SIZE, REPO_STAR_LIMITS, REPO_STAR_TYPE,
};
pub use repo_state::{RepoOp, SpaceCommit, SpaceRepoState};


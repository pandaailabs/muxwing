//! RFC 9180 base mode. The public key is for sealing only. File permissions still
//! control who can publish credentials and routing policy.
use anyhow::{Result, anyhow, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use hpke::{
    Deserializable, Kem, OpModeR, OpModeS, Serializable, aead::ChaCha20Poly1305, kdf::HkdfSha256,
    kem::X25519HkdfSha256, single_shot_open, single_shot_seal,
};
use sha2::{Digest, Sha256};
use zeroize::{Zeroize, Zeroizing};

type Suite = X25519HkdfSha256;
pub(super) type PrivateKey = <Suite as Kem>::PrivateKey;
type PublicKey = <Suite as Kem>::PublicKey;
type Encapped = <Suite as Kem>::EncappedKey;
const INFO: &[u8] = b"muxwing/account/hpke1";
pub const MAX_SECRET_BYTES: usize = 64 * 1024;

pub fn generate() -> (Zeroizing<String>, String) {
    let (sk, pk) = Suite::gen_keypair();
    let mut secret = sk.to_bytes();
    let private = Zeroizing::new(B64.encode(secret.as_slice()));
    secret.as_mut_slice().zeroize();
    (private, B64.encode(pk.to_bytes()))
}

pub(super) fn private_key(encoded: &str) -> Result<PrivateKey> {
    let invalid = || anyhow!("invalid credential private key");
    let bytes = Zeroizing::new(B64.decode(encoded).map_err(|_| invalid())?);
    ensure!(
        bytes.iter().any(|b| *b != 0),
        "invalid credential private key"
    );
    PrivateKey::from_bytes(&bytes).map_err(|_| invalid())
}

pub(super) fn seal(public: &str, aad: &[u8], input: &[u8]) -> Result<String> {
    ensure!(
        (1..=MAX_SECRET_BYTES).contains(&input.len()),
        "invalid credential size"
    );
    let pk =
        PublicKey::from_bytes(&B64.decode(public)?).map_err(|_| anyhow!("invalid public key"))?;
    let (enc, ct) = single_shot_seal::<ChaCha20Poly1305, HkdfSha256, Suite>(
        &OpModeS::Base,
        &pk,
        INFO,
        input,
        aad,
    )
    .map_err(|_| anyhow!("credential encryption failed"))?;
    Ok(format!(
        "hpke1.{}.{}",
        B64.encode(enc.to_bytes()),
        B64.encode(ct)
    ))
}

pub(super) fn open(key: &PrivateKey, aad: &[u8], value: &str) -> Result<String> {
    let invalid = || anyhow!("credential decryption failed");
    ensure!(
        value.len() <= 2 * MAX_SECRET_BYTES,
        "oversized credential envelope"
    );
    let (enc, ct) = value
        .strip_prefix("hpke1.")
        .and_then(|s| s.split_once('.'))
        .ok_or_else(invalid)?;
    let enc =
        Encapped::from_bytes(&B64.decode(enc).map_err(|_| invalid())?).map_err(|_| invalid())?;
    let ct = B64.decode(ct).map_err(|_| invalid())?;
    ensure!(
        (17..=MAX_SECRET_BYTES + 16).contains(&ct.len()),
        "invalid credential size"
    );
    let bytes = single_shot_open::<ChaCha20Poly1305, HkdfSha256, Suite>(
        &OpModeR::Base,
        key,
        &enc,
        INFO,
        &ct,
        aad,
    )
    .map_err(|_| invalid())?;
    String::from_utf8(bytes).map_err(|err| {
        let mut bytes = err.into_bytes();
        bytes.zeroize();
        invalid()
    })
}

pub(super) fn public_key(private: &PrivateKey) -> String {
    B64.encode(Suite::sk_to_pk(private).to_bytes())
}

pub(super) fn fingerprint(public: &str) -> Result<String> {
    let bytes = B64
        .decode(public)
        .map_err(|_| anyhow!("invalid public key"))?;
    PublicKey::from_bytes(&bytes).map_err(|_| anyhow!("invalid public key"))?;
    Ok(format!("{:x}", Sha256::digest(&bytes)))
}

use std::fs::{File, OpenOptions};
use std::io::{Read, Write};

use sha2::{Digest, Sha256};

use super::{DeviceKey, KeyBacking, KeyError};

const DEVICE: &str = "/dev/tpmrm0";

const ST_NO_SESSIONS: u16 = 0x8001;
const ST_SESSIONS: u16 = 0x8002;
const ST_HASHCHECK: u16 = 0x8024;
const CC_CREATE_PRIMARY: u32 = 0x0000_0131;
const CC_SIGN: u32 = 0x0000_015D;
const CC_FLUSH_CONTEXT: u32 = 0x0000_0165;
const RH_OWNER: u32 = 0x4000_0001;
const RH_NULL: u32 = 0x4000_0007;
const RS_PW: u32 = 0x4000_0009;
const ALG_ECC: u16 = 0x0023;
const ALG_SHA256: u16 = 0x000B;
const ALG_NULL: u16 = 0x0010;
const ALG_ECDSA: u16 = 0x0018;
const ECC_NIST_P256: u16 = 0x0003;
const OBJECT_ATTRIBUTES: u32 = (1 << 1) | (1 << 4) | (1 << 5) | (1 << 6) | (1 << 10) | (1 << 18);
const MAX_RESPONSE: usize = 4096;

pub(super) trait Transport {
    fn exchange(&mut self, command: &[u8]) -> Result<Vec<u8>, KeyError>;
}

pub(super) struct Device(File);

impl Device {
    pub(super) fn open() -> Result<Self, KeyError> {
        OpenOptions::new()
            .read(true)
            .write(true)
            .open(DEVICE)
            .map(Self)
            .map_err(|_| KeyError::OsBackedUnavailable)
    }
}

impl Transport for Device {
    fn exchange(&mut self, command: &[u8]) -> Result<Vec<u8>, KeyError> {
        self.0.write_all(command).map_err(io_error)?;
        let mut response = vec![0u8; MAX_RESPONSE];
        let read = self.0.read(&mut response).map_err(io_error)?;
        response.truncate(read);
        Ok(response)
    }
}

fn io_error(error: std::io::Error) -> KeyError {
    KeyError::Unusable(format!("the TPM did not answer: {error}"))
}

fn bad(message: impl Into<String>) -> KeyError {
    KeyError::Unusable(message.into())
}

fn put_u16(out: &mut Vec<u8>, value: u16) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn put_sized(out: &mut Vec<u8>, bytes: &[u8]) {
    put_u16(out, bytes.len() as u16);
    out.extend_from_slice(bytes);
}

fn finish(tag: u16, code: u32, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(10 + body.len());
    put_u16(&mut out, tag);
    put_u32(&mut out, (10 + body.len()) as u32);
    put_u32(&mut out, code);
    out.extend_from_slice(body);
    out
}

fn password_session(auth: &[u8]) -> Vec<u8> {
    let mut area = Vec::new();
    put_u32(&mut area, RS_PW);
    put_u16(&mut area, 0);
    area.push(0);
    put_sized(&mut area, auth);
    let mut out = Vec::new();
    put_u32(&mut out, area.len() as u32);
    out.extend_from_slice(&area);
    out
}

pub(super) fn create_primary_command(salt: &[u8; 32], auth: &[u8; 32]) -> Vec<u8> {
    let mut body = Vec::new();
    put_u32(&mut body, RH_OWNER);
    body.extend_from_slice(&password_session(&[]));

    let mut sensitive = Vec::new();
    put_sized(&mut sensitive, auth);
    put_sized(&mut sensitive, &[]);
    put_sized(&mut body, &sensitive);

    let mut public = Vec::new();
    put_u16(&mut public, ALG_ECC);
    put_u16(&mut public, ALG_SHA256);
    put_u32(&mut public, OBJECT_ATTRIBUTES);
    put_sized(&mut public, &[]);
    put_u16(&mut public, ALG_NULL);
    put_u16(&mut public, ALG_ECDSA);
    put_u16(&mut public, ALG_SHA256);
    put_u16(&mut public, ECC_NIST_P256);
    put_u16(&mut public, ALG_NULL);
    put_sized(&mut public, salt);
    put_sized(&mut public, &[]);
    put_sized(&mut body, &public);

    put_sized(&mut body, &[]);
    put_u32(&mut body, 0);
    finish(ST_SESSIONS, CC_CREATE_PRIMARY, &body)
}

pub(super) fn sign_command(handle: u32, auth: &[u8; 32], digest: &[u8; 32]) -> Vec<u8> {
    let mut body = Vec::new();
    put_u32(&mut body, handle);
    body.extend_from_slice(&password_session(auth));
    put_sized(&mut body, digest);
    put_u16(&mut body, ALG_ECDSA);
    put_u16(&mut body, ALG_SHA256);
    put_u16(&mut body, ST_HASHCHECK);
    put_u32(&mut body, RH_NULL);
    put_sized(&mut body, &[]);
    finish(ST_SESSIONS, CC_SIGN, &body)
}

pub(super) fn flush_command(handle: u32) -> Vec<u8> {
    finish(ST_NO_SESSIONS, CC_FLUSH_CONTEXT, &handle.to_be_bytes())
}

struct Reader<'a> {
    bytes: &'a [u8],
}

impl<'a> Reader<'a> {
    fn take(&mut self, count: usize) -> Result<&'a [u8], KeyError> {
        if self.bytes.len() < count {
            return Err(bad("the TPM response is truncated"));
        }
        let (head, tail) = self.bytes.split_at(count);
        self.bytes = tail;
        Ok(head)
    }

    fn u16(&mut self) -> Result<u16, KeyError> {
        Ok(u16::from_be_bytes(self.take(2)?.try_into().unwrap()))
    }

    fn u32(&mut self) -> Result<u32, KeyError> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn sized(&mut self) -> Result<&'a [u8], KeyError> {
        let length = self.u16()? as usize;
        self.take(length)
    }

    fn expect_u16(&mut self, expected: u16, what: &str) -> Result<(), KeyError> {
        match self.u16()? {
            value if value == expected => Ok(()),
            value => Err(bad(format!("the TPM returned {what} {value:#06x}"))),
        }
    }
}

fn response_body(response: &[u8]) -> Result<Reader<'_>, KeyError> {
    let mut reader = Reader { bytes: response };
    let tag = reader.u16()?;
    let size = reader.u32()? as usize;
    let code = reader.u32()?;
    if tag != ST_SESSIONS && tag != ST_NO_SESSIONS {
        return Err(bad(format!("the TPM returned tag {tag:#06x}")));
    }
    if size != response.len() {
        return Err(bad("the TPM response length is inconsistent"));
    }
    if code != 0 {
        return Err(bad(format!(
            "the TPM refused the command (response {code:#010x})"
        )));
    }
    Ok(reader)
}

fn fixed32(bytes: &[u8]) -> Result<[u8; 32], KeyError> {
    if bytes.len() > 32 {
        return Err(bad("the TPM returned an oversized P-256 coordinate"));
    }
    let mut out = [0u8; 32];
    out[32 - bytes.len()..].copy_from_slice(bytes);
    Ok(out)
}

pub(super) fn parse_create_primary(response: &[u8]) -> Result<(u32, [u8; 65]), KeyError> {
    let mut reader = response_body(response)?;
    let handle = reader.u32()?;
    reader.u32()?;
    let mut public = Reader {
        bytes: reader.sized()?,
    };
    public.expect_u16(ALG_ECC, "key type")?;
    public.u16()?;
    public.u32()?;
    public.sized()?;
    public.expect_u16(ALG_NULL, "symmetric algorithm")?;
    public.expect_u16(ALG_ECDSA, "signing scheme")?;
    public.expect_u16(ALG_SHA256, "scheme hash")?;
    public.expect_u16(ECC_NIST_P256, "curve")?;
    public.expect_u16(ALG_NULL, "key derivation")?;
    let x = fixed32(public.sized()?)?;
    let y = fixed32(public.sized()?)?;
    let mut point = [0u8; 65];
    point[0] = 4;
    point[1..33].copy_from_slice(&x);
    point[33..].copy_from_slice(&y);
    Ok((handle, point))
}

fn der_integer(out: &mut Vec<u8>, value: &[u8]) {
    let trimmed = match value.iter().position(|byte| *byte != 0) {
        Some(start) => &value[start..],
        None => &[0],
    };
    let pad = trimmed[0] & 0x80 != 0;
    out.push(0x02);
    out.push((trimmed.len() + usize::from(pad)) as u8);
    if pad {
        out.push(0);
    }
    out.extend_from_slice(trimmed);
}

pub(super) fn parse_sign(response: &[u8]) -> Result<Vec<u8>, KeyError> {
    let mut reader = response_body(response)?;
    reader.u32()?;
    reader.expect_u16(ALG_ECDSA, "signature algorithm")?;
    reader.expect_u16(ALG_SHA256, "signature hash")?;
    let r = fixed32(reader.sized()?)?;
    let s = fixed32(reader.sized()?)?;
    let mut content = Vec::with_capacity(70);
    der_integer(&mut content, &r);
    der_integer(&mut content, &s);
    let mut der = vec![0x30, content.len() as u8];
    der.extend_from_slice(&content);
    Ok(der)
}

fn create_primary(
    transport: &mut impl Transport,
    salt: &[u8; 32],
    auth: &[u8; 32],
) -> Result<(u32, [u8; 65]), KeyError> {
    let response = transport.exchange(&create_primary_command(salt, auth))?;
    parse_create_primary(&response)
}

fn flush(transport: &mut impl Transport, handle: u32) {
    let _ = transport.exchange(&flush_command(handle));
}

pub(super) fn derive_public_key(
    transport: &mut impl Transport,
    salt: &[u8; 32],
    auth: &[u8; 32],
) -> Result<[u8; 65], KeyError> {
    let (handle, public) = create_primary(transport, salt, auth)?;
    flush(transport, handle);
    Ok(public)
}

fn sign_with_primary(
    transport: &mut impl Transport,
    key: &TpmKey,
    message: &[u8],
) -> Result<Vec<u8>, KeyError> {
    let (handle, public) = create_primary(transport, &key.salt, &key.auth)?;
    let outcome = if public != key.public {
        Err(KeyError::PublicKeyMismatch)
    } else {
        let digest: [u8; 32] = Sha256::digest(message).into();
        transport
            .exchange(&sign_command(handle, &key.auth, &digest))
            .and_then(|response| parse_sign(&response))
    };
    flush(transport, handle);
    outcome
}

pub(super) struct TpmKey {
    pub(super) salt: [u8; 32],
    pub(super) auth: [u8; 32],
    pub(super) public: [u8; 65],
}

impl DeviceKey for TpmKey {
    fn backing(&self) -> KeyBacking {
        KeyBacking::OsBacked
    }

    fn public_key(&self) -> [u8; 65] {
        self.public
    }

    fn sign(&self, message: &[u8]) -> Result<Vec<u8>, KeyError> {
        sign_with_primary(&mut Device::open()?, self, message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_lc_rs::rand::SystemRandom;
    use aws_lc_rs::signature::{
        EcdsaKeyPair, KeyPair, UnparsedPublicKey, ECDSA_P256_SHA256_ASN1,
        ECDSA_P256_SHA256_FIXED_SIGNING,
    };

    fn header(tag: u16, size: usize, code: u32) -> Vec<u8> {
        let mut out = tag.to_be_bytes().to_vec();
        out.extend_from_slice(&(size as u32).to_be_bytes());
        out.extend_from_slice(&code.to_be_bytes());
        out
    }

    fn sized(out: &mut Vec<u8>, bytes: &[u8]) {
        out.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
        out.extend_from_slice(bytes);
    }

    fn response(body: &[u8]) -> Vec<u8> {
        let mut out = header(0x8002, 10 + body.len(), 0);
        out.extend_from_slice(body);
        out
    }

    #[test]
    fn create_primary_marshals_the_spec_layout() {
        let command = create_primary_command(&[0xAA; 32], &[0x55; 32]);
        let mut expected = header(0x8002, 129, 0x0000_0131);
        expected.extend_from_slice(&[0x40, 0, 0, 0x01]);
        expected.extend_from_slice(&[0, 0, 0, 9, 0x40, 0, 0, 9, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[0, 36, 0, 32]);
        expected.extend_from_slice(&[0x55; 32]);
        expected.extend_from_slice(&[0, 0]);
        expected.extend_from_slice(&[0, 56, 0x00, 0x23, 0x00, 0x0B, 0x00, 0x04, 0x04, 0x72]);
        expected.extend_from_slice(&[
            0, 0, 0x00, 0x10, 0x00, 0x18, 0x00, 0x0B, 0x00, 0x03, 0x00, 0x10,
        ]);
        expected.extend_from_slice(&[0, 32]);
        expected.extend_from_slice(&[0xAA; 32]);
        expected.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(command, expected);
    }

    #[test]
    fn sign_marshals_a_password_session_and_a_null_hashcheck_ticket() {
        let command = sign_command(0x8000_0000, &[0x55; 32], &[0x11; 32]);
        let mut expected = header(0x8002, 105, 0x0000_015D);
        expected.extend_from_slice(&[0x80, 0, 0, 0]);
        expected.extend_from_slice(&[0, 0, 0, 41, 0x40, 0, 0, 9, 0, 0, 0, 0, 32]);
        expected.extend_from_slice(&[0x55; 32]);
        expected.extend_from_slice(&[0, 32]);
        expected.extend_from_slice(&[0x11; 32]);
        expected.extend_from_slice(&[0x00, 0x18, 0x00, 0x0B, 0x80, 0x24, 0x40, 0, 0, 7, 0, 0]);
        assert_eq!(command, expected);
        assert_eq!(
            flush_command(0x8000_0001),
            [0x80, 0x01, 0, 0, 0, 14, 0, 0, 1, 0x65, 0x80, 0, 0, 1]
        );
    }

    #[test]
    fn a_create_primary_response_yields_the_uncompressed_point() {
        let mut public = vec![0x00, 0x23, 0x00, 0x0B, 0x00, 0x04, 0x04, 0x72, 0, 0];
        public.extend_from_slice(&[0x00, 0x10, 0x00, 0x18, 0x00, 0x0B, 0x00, 0x03, 0x00, 0x10]);
        sized(&mut public, &[0x01; 32]);
        sized(&mut public, &[0x02; 31]);
        let mut parameters = Vec::new();
        sized(&mut parameters, &public);
        parameters.extend_from_slice(&[0; 12]);
        let mut body = 0x8000_0000u32.to_be_bytes().to_vec();
        body.extend_from_slice(&(parameters.len() as u32).to_be_bytes());
        body.extend_from_slice(&parameters);
        let (handle, point) = parse_create_primary(&response(&body)).unwrap();
        assert_eq!(handle, 0x8000_0000);
        assert_eq!(point[0], 4);
        assert_eq!(&point[1..33], &[0x01; 32]);
        assert_eq!(point[33], 0);
        assert_eq!(&point[34..], &[0x02; 31]);
    }

    #[test]
    fn a_sign_response_becomes_der_the_runner_verifies() {
        let pkcs8 =
            EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &SystemRandom::new())
                .unwrap();
        let pair =
            EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, pkcs8.as_ref()).unwrap();
        let raw = pair.sign(&SystemRandom::new(), b"message").unwrap();
        let (r, s) = raw.as_ref().split_at(32);
        let mut signature = vec![0x00, 0x18, 0x00, 0x0B];
        sized(&mut signature, r);
        sized(&mut signature, s);
        let mut body = (signature.len() as u32).to_be_bytes().to_vec();
        body.extend_from_slice(&signature);
        let der = parse_sign(&response(&body)).unwrap();
        UnparsedPublicKey::new(&ECDSA_P256_SHA256_ASN1, pair.public_key().as_ref())
            .verify(b"message", &der)
            .unwrap();
    }

    #[test]
    #[ignore = "needs a usable /dev/tpmrm0"]
    fn hardware_key_signs_and_reloads() {
        let (key, material) = super::super::create_key(KeyBacking::OsBacked).unwrap();
        let signature = key.sign(b"message").unwrap();
        UnparsedPublicKey::new(&ECDSA_P256_SHA256_ASN1, key.public_key())
            .verify(b"message", &signature)
            .unwrap();
        let reloaded = super::super::load_key(&material).unwrap();
        assert_eq!(reloaded.public_key(), key.public_key());
    }
}

//! Postgres SASL server-side exchange for SCRAM-SHA-256 and SCRAM-SHA-256-PLUS
//! (RFC 5802 / RFC 5929 / RFC 7677).
//!
//! The cryptographic core lives in `surrealdb_iam::scram`, reached here
//! through [`ScramAuth`]; this module owns the SCRAM message parsing/formatting,
//! server-nonce generation, `tls-server-end-point` channel-binding derivation,
//! and the AuthMessage assembly Postgres SASL requires.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use rand::TryRngCore;
use rand::rngs::OsRng;
use sha2::{Digest, Sha256, Sha384, Sha512};
use surrealdb_core::iam::verify::ScramAuth;
use surrealdb_iam::scram;

use super::error::PgError;

/// Plain SCRAM-SHA-256 mechanism name.
pub(super) const MECHANISM: &str = scram::MECHANISM;

/// SCRAM-SHA-256 with `tls-server-end-point` channel binding (RFC 7677).
pub(super) const MECHANISM_PLUS: &str = "SCRAM-SHA-256-PLUS";

/// Length in bytes of the random server nonce (before base64).
const SERVER_NONCE_LEN: usize = 18;

/// OID bytes (DER value without tag/length) for X.509 signature algorithms that
/// map to SHA-384 under RFC 5929 §4.1.
const OID_SHA384_RSA: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x0c];
const OID_ECDSA_SHA384: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x03];

/// OID bytes for X.509 signature algorithms that map to SHA-512 under RFC 5929 §4.1.
const OID_SHA512_RSA: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x0d];
const OID_ECDSA_SHA512: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x04];
const OID_ED448: &[u8] = &[0x2b, 0x65, 0x71];

/// Extract the first `CERTIFICATE` block from a PEM string and compute its RFC 5929
/// `tls-server-end-point` channel-binding data.
#[cfg(feature = "listener")]
pub(crate) fn tls_server_end_point_from_pem(pem: &str) -> Option<Vec<u8>> {
	const BEGIN: &str = "-----BEGIN CERTIFICATE-----";
	const END: &str = "-----END CERTIFICATE-----";
	let start = pem.find(BEGIN)? + BEGIN.len();
	let rest = &pem[start..];
	let end = rest.find(END)?;
	let b64: String = rest[..end].chars().filter(|c| !c.is_ascii_whitespace()).collect();
	let der = STANDARD.decode(&b64).ok()?;
	Some(tls_server_end_point_from_der(&der))
}

/// Compute the RFC 5929 §4.1 `tls-server-end-point` channel-binding data for a DER-encoded
/// X.509 leaf certificate.
///
/// Uses the certificate's signature hash when it is SHA-384 or SHA-512, and SHA-256 otherwise
/// (including MD5, SHA-1, SHA-256, Ed25519, and RSASSA-PSS per RFC 5929 §4.1 and PostgreSQL).
pub(crate) fn tls_server_end_point_from_der(der: &[u8]) -> Vec<u8> {
	match extract_x509_sig_alg_oid(der) {
		Some(oid) if oid == OID_SHA384_RSA || oid == OID_ECDSA_SHA384 => {
			Sha384::digest(der).to_vec()
		}
		Some(oid) if oid == OID_SHA512_RSA || oid == OID_ECDSA_SHA512 || oid == OID_ED448 => {
			Sha512::digest(der).to_vec()
		}
		_ => Sha256::digest(der).to_vec(),
	}
}

/// Read one DER TLV (`tag`, `value`, `remaining`).
fn read_der_tlv(input: &[u8]) -> Option<(u8, &[u8], &[u8])> {
	let (&tag, rest) = input.split_first()?;
	let (&len_byte, mut rest) = rest.split_first()?;
	let len = if len_byte & 0x80 == 0 {
		usize::from(len_byte)
	} else {
		let count = usize::from(len_byte & 0x7f);
		if count == 0 || count > 4 || rest.len() < count {
			return None;
		}
		let mut len = 0usize;
		for &b in &rest[..count] {
			len = (len << 8) | usize::from(b);
		}
		rest = &rest[count..];
		len
	};
	if rest.len() < len {
		return None;
	}
	Some((tag, &rest[..len], &rest[len..]))
}

/// Extract the outer `Certificate.signatureAlgorithm.algorithm` OID bytes from a DER X.509 cert.
fn extract_x509_sig_alg_oid(der: &[u8]) -> Option<&[u8]> {
	// Certificate ::= SEQUENCE { tbsCertificate, signatureAlgorithm, signatureValue }
	let (cert_tag, cert_body, _) = read_der_tlv(der)?;
	if cert_tag != 0x30 {
		return None;
	}
	// Skip tbsCertificate (SEQUENCE).
	let (tbs_tag, _, after_tbs) = read_der_tlv(cert_body)?;
	if tbs_tag != 0x30 {
		return None;
	}
	// signatureAlgorithm ::= AlgorithmIdentifier ::= SEQUENCE { algorithm OBJECT IDENTIFIER, ... }
	let (alg_tag, alg_body, _) = read_der_tlv(after_tbs)?;
	if alg_tag != 0x30 {
		return None;
	}
	let (oid_tag, oid_bytes, _) = read_der_tlv(alg_body)?;
	(oid_tag == 0x06).then_some(oid_bytes)
}

/// A SCRAM-SHA-256 / SCRAM-SHA-256-PLUS exchange in progress, holding the state
/// needed to validate `c=` and assemble the final AuthMessage across the two client
/// round-trips.
pub(super) struct ScramExchange {
	client_first_bare: String,
	server_first: String,
	nonce: String,
	/// Expected base64 `c=` attribute value in `client-final`:
	/// `base64(gs2-header || channel-binding-data)`.
	expected_cbind: String,
}

impl ScramExchange {
	/// Process the client-first message and produce the server-first message
	/// (`r=<combined-nonce>,s=<salt>,i=<iterations>`) from the verifier's salt
	/// and iteration count.
	///
	/// `channel_binding` is `Some(cb)` when the server advertised `SCRAM-SHA-256-PLUS`
	/// over TLS with `tls-server-end-point` data `cb`; `used_plus` indicates whether
	/// the client selected `SCRAM-SHA-256-PLUS`.
	pub(super) fn start(
		client_first: &[u8],
		salt: &[u8],
		iterations: u32,
		channel_binding: Option<&[u8]>,
		used_plus: bool,
	) -> Result<(Self, String), PgError> {
		let client_first = std::str::from_utf8(client_first)
			.map_err(|_| PgError::protocol("SCRAM client-first is not valid UTF-8"))?;
		let (gs2_header, flag, bare) = split_client_first(client_first)
			.ok_or_else(|| PgError::protocol("malformed SCRAM client-first message"))?;

		let expected_cbind = if used_plus {
			let Some(cb_data) = channel_binding else {
				return Err(PgError::protocol(
					"SCRAM-SHA-256-PLUS requires TLS channel binding data",
				));
			};
			if flag != "p=tls-server-end-point" {
				return Err(PgError::protocol(format!(
					"unsupported SCRAM channel binding type \"{flag}\"; expected p=tls-server-end-point"
				)));
			}
			let mut cbind_input = Vec::with_capacity(gs2_header.len() + cb_data.len());
			cbind_input.extend_from_slice(gs2_header.as_bytes());
			cbind_input.extend_from_slice(cb_data);
			STANDARD.encode(&cbind_input)
		} else {
			match (flag, channel_binding.is_some()) {
				("n", _) => STANDARD.encode(gs2_header.as_bytes()),
				("y", false) => STANDARD.encode(gs2_header.as_bytes()),
				("y", true) => {
					// RFC 5802 §6: server advertised -PLUS, so client sending 'y'
					// indicates an active downgrade attack.
					return Err(PgError::invalid_password(
						"SCRAM channel binding downgrade detected: client sent 'y' while server supports SCRAM-SHA-256-PLUS",
					));
				}
				_ => {
					return Err(PgError::protocol(
						"SCRAM channel binding flag is incompatible with plain SCRAM-SHA-256",
					));
				}
			}
		};

		let client_nonce =
			attr(bare, 'r').ok_or_else(|| PgError::protocol("SCRAM client-first missing nonce"))?;
		let nonce = format!("{client_nonce}{}", generate_nonce()?);
		let server_first = format!("r={nonce},s={},i={iterations}", STANDARD.encode(salt));
		Ok((
			Self {
				client_first_bare: bare.to_string(),
				server_first: server_first.clone(),
				nonce,
				expected_cbind,
			},
			server_first,
		))
	}

	/// Verify the client-final message against `scram` and produce the
	/// server-final message (`v=<server-signature>`). Returns an error (mapped to
	/// a failed auth) when the channel binding, nonce, or client proof does not verify.
	pub(super) fn finish(&self, client_final: &[u8], scram: &ScramAuth) -> Result<String, PgError> {
		let (proof, auth_message) = self.client_final_parts(client_final)?;
		if !scram.verify_client_proof(auth_message.as_bytes(), &proof) {
			return Err(PgError::invalid_password("SCRAM authentication failed"));
		}
		let signature = scram.server_signature(auth_message.as_bytes());
		Ok(format!("v={}", STANDARD.encode(signature)))
	}

	/// Parse the client-final message: verify its `c=` channel-binding input and
	/// combined nonce, decode its proof, and assemble the AuthMessage
	/// (`client-first-bare , server-first , client-final-without-proof`). Kept
	/// separate from the cryptographic check so the wire assembly is testable.
	fn client_final_parts(&self, client_final: &[u8]) -> Result<(Vec<u8>, String), PgError> {
		let client_final = std::str::from_utf8(client_final)
			.map_err(|_| PgError::protocol("SCRAM client-final is not valid UTF-8"))?;
		let cbind = attr(client_final, 'c')
			.ok_or_else(|| PgError::protocol("SCRAM client-final missing channel binding"))?;
		if cbind != self.expected_cbind {
			return Err(PgError::invalid_password("SCRAM channel binding mismatch"));
		}
		let echoed = attr(client_final, 'r')
			.ok_or_else(|| PgError::protocol("SCRAM client-final missing nonce"))?;
		if echoed != self.nonce {
			return Err(PgError::invalid_password("SCRAM nonce mismatch"));
		}
		let proof_b64 = attr(client_final, 'p')
			.ok_or_else(|| PgError::protocol("SCRAM client-final missing proof"))?;
		let proof = STANDARD
			.decode(proof_b64)
			.map_err(|_| PgError::protocol("SCRAM client proof is not valid base64"))?;
		// client-final-without-proof is everything up to the trailing `,p=`.
		let without_proof = client_final
			.rsplit_once(",p=")
			.map(|(head, _)| head)
			.ok_or_else(|| PgError::protocol("malformed SCRAM client-final message"))?;
		let auth_message =
			format!("{},{},{}", self.client_first_bare, self.server_first, without_proof);
		Ok((proof, auth_message))
	}
}

/// Split `client-first` into `(gs2_header, cbind_flag, client_first_bare)`, where
/// `gs2_header` is `<cbind-flag>,<authzid>,` including both commas.
fn split_client_first(msg: &str) -> Option<(&str, &str, &str)> {
	let first_comma = msg.find(',')?;
	let rest_after_first = &msg[first_comma + 1..];
	let second_comma_rel = rest_after_first.find(',')?;
	let header_end = first_comma + 1 + second_comma_rel + 1;
	Some((&msg[..header_end], &msg[..first_comma], &msg[header_end..]))
}

/// The value of a SCRAM attribute `<key>=<value>` within a comma-separated
/// message, or `None` if absent.
fn attr(msg: &str, key: char) -> Option<&str> {
	msg.split(',').find_map(|field| {
		let mut chars = field.chars();
		(chars.next()? == key && chars.next()? == '=').then(|| &field[2..])
	})
}

/// A fresh server nonce: comma-free printable ASCII (base64 of random bytes),
/// drawn from OS entropy. Fails closed if the OS RNG is unavailable rather than
/// falling back to a non-cryptographic source, since the nonce underpins the
/// exchange's replay and downgrade protection.
fn generate_nonce() -> Result<String, PgError> {
	let mut bytes = [0u8; SERVER_NONCE_LEN];
	OsRng
		.try_fill_bytes(&mut bytes)
		.map_err(|_| PgError::internal("failed to obtain secure randomness for the SCRAM nonce"))?;
	Ok(STANDARD.encode(bytes))
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn parses_client_first() {
		assert_eq!(split_client_first("n,,n=user,r=abc"), Some(("n,,", "n", "n=user,r=abc")));
		assert_eq!(
			split_client_first("p=tls-server-end-point,,n=user,r=abc"),
			Some(("p=tls-server-end-point,,", "p=tls-server-end-point", "n=user,r=abc"))
		);
		assert_eq!(attr("n=user,r=abc", 'r'), Some("abc"));
		assert_eq!(attr("n=user,r=abc", 'z'), None);
		// A base64 proof value (with `+`/`/`/`=`) is returned intact.
		assert_eq!(attr("c=biws,r=xy,p=aB+/c9==", 'p'), Some("aB+/c9=="));
	}

	#[test]
	fn start_builds_server_first() {
		let (exchange, server_first) =
			ScramExchange::start(b"n,,n=user,r=clientNONCE", &[0u8; 16], 4096, None, false)
				.unwrap();
		assert!(server_first.starts_with("r=clientNONCE"), "server nonce must extend the client's");
		assert!(server_first.contains(",i=4096"));
		assert_eq!(exchange.client_first_bare, "n=user,r=clientNONCE");
		assert_eq!(exchange.expected_cbind, "biws");
	}

	#[test]
	fn channel_binding_flags_and_downgrade_protection() {
		let cb = [0xabu8; 32];
		// Plain SCRAM without server -PLUS accepts 'n' and 'y', rejects 'p='.
		assert!(
			ScramExchange::start(
				b"p=tls-server-end-point,,n=user,r=abc",
				&[0u8; 16],
				4096,
				None,
				false
			)
			.is_err()
		);
		assert!(ScramExchange::start(b"n,,n=user,r=abc", &[0u8; 16], 4096, None, false).is_ok());
		assert!(ScramExchange::start(b"y,,n=user,r=abc", &[0u8; 16], 4096, None, false).is_ok());

		// Plain SCRAM when server DID advertise -PLUS accepts 'n' and rejects 'y' (downgrade!).
		assert!(
			ScramExchange::start(b"n,,n=user,r=abc", &[0u8; 16], 4096, Some(&cb), false).is_ok()
		);
		assert!(
			ScramExchange::start(b"y,,n=user,r=abc", &[0u8; 16], 4096, Some(&cb), false).is_err(),
			"expected 'y' to be rejected as a downgrade when server advertised -PLUS"
		);

		// SCRAM-SHA-256-PLUS requires 'p=tls-server-end-point' and verifies c= with cb bytes.
		let (ex, _) = ScramExchange::start(
			b"p=tls-server-end-point,,n=user,r=abc",
			&[0u8; 16],
			4096,
			Some(&cb),
			true,
		)
		.unwrap();
		let mut expected_raw = b"p=tls-server-end-point,,".to_vec();
		expected_raw.extend_from_slice(&cb);
		assert_eq!(ex.expected_cbind, STANDARD.encode(&expected_raw));
		assert!(
			ScramExchange::start(b"p=tls-unique,,n=user,r=abc", &[0u8; 16], 4096, Some(&cb), true)
				.is_err()
		);
		// Wrong c= in client-final must fail.
		let bad_final = format!("c=biws,r={},p=AAAA", ex.nonce);
		assert!(ex.client_final_parts(bad_final.as_bytes()).is_err());
	}

	/// RFC 7677 §3 worked example (user "user", password "pencil"): with the
	/// example's fixed nonce, the client-final message must yield exactly the
	/// example's AuthMessage and decode to the example's proof. Cross-checks the
	/// nonce-echo check and AuthMessage assembly against a known vector.
	#[test]
	fn rfc7677_client_final_assembly() {
		let nonce = "rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0";
		let server_first = format!("r={nonce},s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096");
		let exchange = ScramExchange {
			client_first_bare: "n=user,r=rOprNGfwEbeRWgbNEkqO".to_string(),
			server_first: server_first.clone(),
			nonce: nonce.to_string(),
			expected_cbind: "biws".to_string(),
		};
		let client_final =
			format!("c=biws,r={nonce},p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=");
		let (proof, auth_message) = exchange.client_final_parts(client_final.as_bytes()).unwrap();
		assert_eq!(
			auth_message,
			format!("n=user,r=rOprNGfwEbeRWgbNEkqO,{server_first},c=biws,r={nonce}")
		);
		assert_eq!(proof, STANDARD.decode("dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=").unwrap());

		// A mismatched echoed nonce is rejected before proof decoding.
		let bad = "c=biws,r=someoneelse,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=";
		assert!(exchange.client_final_parts(bad.as_bytes()).is_err());
	}

	#[test]
	fn tls_server_end_point_der_selects_hash_by_signature_algorithm() {
		// Minimal synthetic DER Certificate: SEQUENCE { SEQUENCE {}, SEQUENCE { OID }, BIT STRING }
		fn synthetic_cert(oid: &[u8]) -> Vec<u8> {
			let mut alg = vec![0x06, oid.len() as u8];
			alg.extend_from_slice(oid);
			let mut alg_seq = vec![0x30, alg.len() as u8];
			alg_seq.extend_from_slice(&alg);
			let mut body = vec![0x30, 0x00]; // empty tbsCertificate
			body.extend_from_slice(&alg_seq);
			let mut cert = vec![0x30, body.len() as u8];
			cert.extend_from_slice(&body);
			cert
		}

		let sha256_cert = synthetic_cert(&[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x0b]);
		assert_eq!(tls_server_end_point_from_der(&sha256_cert).len(), 32);

		let sha384_cert = synthetic_cert(OID_ECDSA_SHA384);
		assert_eq!(tls_server_end_point_from_der(&sha384_cert).len(), 48);

		let sha512_cert = synthetic_cert(OID_SHA512_RSA);
		assert_eq!(tls_server_end_point_from_der(&sha512_cert).len(), 64);
	}
}

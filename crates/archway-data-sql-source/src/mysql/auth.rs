use super::{Error, Result};
use sha2::{Digest, Sha256};

pub(super) fn response(plugin: &[u8], salt: &[u8], password: &[u8]) -> Result<Vec<u8>> {
    match plugin {
        b"mysql_clear_password" => Ok([password, &[0]].concat()),
        b"mysql_native_password" | b"caching_sha2_password" if password.is_empty() => Ok(vec![]),
        b"mysql_native_password" if salt.len() == 20 => {
            let first = sha1(password);
            let mask = sha1(&[salt, &sha1(&first)].concat());
            Ok(first.iter().zip(mask).map(|(a, b)| a ^ b).collect())
        }
        b"caching_sha2_password" if salt.len() == 20 => {
            let first = Sha256::digest(password);
            let mask = Sha256::new()
                .chain_update(Sha256::digest(first))
                .chain_update(salt)
                .finalize();
            Ok(first.iter().zip(mask).map(|(a, b)| a ^ b).collect())
        }
        _ => Err(Error::Protocol),
    }
}

// RFC 3174, for interoperability with mysql_native_password.
fn sha1(input: &[u8]) -> [u8; 20] {
    let mut padded = input.to_vec();
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&((input.len() as u64) * 8).to_be_bytes());
    let mut state = [
        0x67452301u32,
        0xefcdab89,
        0x98badcfe,
        0x10325476,
        0xc3d2e1f0,
    ];
    for block in padded.as_chunks::<64>().0 {
        let mut words = [0u32; 80];
        for (word, bytes) in words.iter_mut().zip(block.as_chunks::<4>().0) {
            *word = u32::from_be_bytes(*bytes);
        }
        for i in 16..80 {
            words[i] = (words[i - 3] ^ words[i - 8] ^ words[i - 14] ^ words[i - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = state;
        for (i, w) in words.into_iter().enumerate() {
            let (f, k) = match i {
                0..20 => ((b & c) | (!b & d), 0x5a827999),
                20..40 => (b ^ c ^ d, 0x6ed9eba1),
                40..60 => ((b & c) | (b & d) | (c & d), 0x8f1bbcdc),
                _ => (b ^ c ^ d, 0xca62c1d6),
            };
            let next = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(w);
            (a, b, c, d, e) = (next, a, b.rotate_left(30), c, d);
        }
        for (s, v) in state.iter_mut().zip([a, b, c, d, e]) {
            *s = s.wrapping_add(v);
        }
    }
    let mut digest = [0u8; 20];
    for (bytes, word) in digest.as_chunks_mut::<4>().0.iter_mut().zip(state) {
        bytes.copy_from_slice(&word.to_be_bytes());
    }
    digest
}

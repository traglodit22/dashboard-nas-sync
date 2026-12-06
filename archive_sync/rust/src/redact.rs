/// Masks bearer tokens and JSON OAuth tokens before logging or reporting errors.
pub fn redact_secrets(input: &str, secrets: &[&str]) -> String {
    let mut out = input.to_string();
    for s in secrets {
        if !s.is_empty() && s.len() >= 6 {
            out = out.replace(s, "[REDACTED]");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_tokens() {
        let s = redact_secrets("Authorization: Bearer super_secret_tok failed", &["super_secret_tok"]);
        assert_eq!(s, "Authorization: Bearer [REDACTED] failed");
    }
}

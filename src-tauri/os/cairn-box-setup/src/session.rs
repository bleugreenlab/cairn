use std::time::{Duration, Instant};
use zeroize::Zeroizing;

pub const DEFAULT_CODE_LENGTH: u8 = 6;
pub const ATTEMPTS_PER_CODE: u8 = 3;
pub const CODES_PER_BOOT: u8 = 5;
pub const TYPED_ATTEMPTS_PER_SETUP: u8 = 3;
pub const STICK_ATTEMPTS_PER_SETUP: u8 = 3;
pub const CODE_LIFETIME: Duration = Duration::from_secs(600);
pub const RESUME_IDLE: Duration = Duration::from_secs(7200);

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum SessionError {
    #[error("Unsupported pairing code length")]
    CodeLength,
    #[error("The pairing code must contain exactly the displayed number of ASCII digits")]
    CodeFormat,
    #[error("Could not generate a pairing code")]
    Random,
    #[error("The current pairing code is still active")]
    CodeActive,
    #[error("No pairing codes remain in this boot")]
    BootLimit,
    #[error("No attempts remain for this pairing code")]
    CodeLimit,
    #[error("No pairing attempts remain for this setup")]
    SetupLimit,
    #[error("The local console can reset the budget only after the last code expires or is used")]
    RearmUnavailable,
    #[error("This pairing code is not active")]
    CodeExpired,
}

pub struct ConsoleCode(Zeroizing<Vec<u8>>);

impl ConsoleCode {
    pub fn parse(length: u8, value: &[u8]) -> Result<Self, SessionError> {
        validate_length(length)?;
        if value.len() != usize::from(length) || !value.iter().all(u8::is_ascii_digit) {
            return Err(SessionError::CodeFormat);
        }
        Ok(Self(Zeroizing::new(value.to_vec())))
    }

    pub fn digits(&self) -> &[u8] {
        &self.0
    }

    fn generate(length: u8) -> Result<Self, SessionError> {
        let mut digits = Zeroizing::new(Vec::with_capacity(usize::from(length)));
        let mut bytes = Zeroizing::new([0u8; 16]);
        while digits.len() < usize::from(length) {
            getrandom::fill(bytes.as_mut()).map_err(|_| SessionError::Random)?;
            for &byte in bytes.iter().filter(|&&byte| byte < 250) {
                digits.push(b'0' + byte % 10);
                if digits.len() == usize::from(length) {
                    break;
                }
            }
        }
        Ok(Self(digits))
    }
}

pub(crate) fn validate_length(length: u8) -> Result<(), SessionError> {
    if (6..=8).contains(&length) {
        Ok(())
    } else {
        Err(SessionError::CodeLength)
    }
}

struct IssuedCode {
    code: ConsoleCode,
    expires: Instant,
    attempts: u8,
}

pub struct BootCodes {
    length: u8,
    guessed: u8,
    active: Option<IssuedCode>,
}

impl BootCodes {
    pub fn new(length: u8) -> Result<Self, SessionError> {
        validate_length(length)?;
        Ok(Self {
            length,
            guessed: 0,
            active: None,
        })
    }

    pub fn issue(&mut self) -> Result<&ConsoleCode, SessionError> {
        self.issue_at(Instant::now())
    }

    fn issue_at(&mut self, now: Instant) -> Result<&ConsoleCode, SessionError> {
        if self
            .active
            .as_ref()
            .is_some_and(|code| now < code.expires && code.attempts < ATTEMPTS_PER_CODE)
        {
            return Err(SessionError::CodeActive);
        }
        if self.guessed >= CODES_PER_BOOT {
            return Err(SessionError::BootLimit);
        }
        let active = self.active.insert(IssuedCode {
            code: ConsoleCode::generate(self.length)?,
            expires: now + CODE_LIFETIME,
            attempts: 0,
        });
        Ok(&active.code)
    }

    pub(crate) fn code_at(&self, now: Instant) -> Result<&ConsoleCode, SessionError> {
        let active = self.active.as_ref().ok_or(SessionError::CodeExpired)?;
        if now >= active.expires {
            return Err(SessionError::CodeExpired);
        }
        if active.attempts >= ATTEMPTS_PER_CODE {
            return Err(SessionError::CodeLimit);
        }
        Ok(&active.code)
    }

    pub(crate) fn charge_before_b(&mut self, now: Instant) -> Result<Instant, SessionError> {
        self.code_at(now)?;
        let active = self.active.as_mut().ok_or(SessionError::CodeExpired)?;
        if active.attempts == 0 {
            self.guessed += 1;
        }
        active.attempts += 1;
        Ok(active.expires)
    }

    pub(crate) fn rearm_at(&mut self, now: Instant) -> Result<(), SessionError> {
        if self.guessed != CODES_PER_BOOT || self.code_at(now).is_ok() {
            return Err(SessionError::RearmUnavailable);
        }
        self.active = None;
        self.guessed = 0;
        Ok(())
    }

    pub(crate) fn paired(&mut self) {
        self.active = None;
    }
}

#[derive(Default)]
pub struct TypedAttempts(u8);

#[derive(Default)]
pub struct StickAttempts(u8);

impl StickAttempts {
    pub(crate) fn budget(&mut self) -> Budget<'_> {
        Budget {
            used: &mut self.0,
            limit: STICK_ATTEMPTS_PER_SETUP,
        }
    }
}

impl TypedAttempts {
    pub(crate) fn budget(&mut self) -> Budget<'_> {
        Budget {
            used: &mut self.0,
            limit: TYPED_ATTEMPTS_PER_SETUP,
        }
    }
}

pub(crate) struct Budget<'a> {
    used: &'a mut u8,
    limit: u8,
}

impl Budget<'_> {
    pub(crate) fn check(&self) -> Result<(), SessionError> {
        if *self.used >= self.limit {
            return Err(SessionError::SetupLimit);
        }
        Ok(())
    }

    pub(crate) fn charge(&mut self) -> Result<(), SessionError> {
        self.check()?;
        *self.used += 1;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_refund_for_dropped_attempts_and_no_sixth_code() {
        let now = Instant::now();
        let mut codes = BootCodes::new(DEFAULT_CODE_LENGTH).unwrap();
        for _ in 0..CODES_PER_BOOT {
            assert_eq!(codes.issue_at(now).unwrap().digits().len(), 6);
            for _ in 0..ATTEMPTS_PER_CODE {
                assert_eq!(codes.charge_before_b(now), Ok(now + CODE_LIFETIME));
            }
            assert_eq!(codes.charge_before_b(now), Err(SessionError::CodeLimit));
        }
        assert!(matches!(codes.issue_at(now), Err(SessionError::BootLimit)));
        codes.rearm_at(now).unwrap();
        assert!(codes.issue_at(now).is_ok());
    }

    #[test]
    fn only_codes_with_a_guess_count_toward_the_boot_limit() {
        let mut now = Instant::now();
        let mut codes = BootCodes::new(DEFAULT_CODE_LENGTH).unwrap();
        for _ in 0..3 * CODES_PER_BOOT {
            codes.issue_at(now).unwrap();
            now += CODE_LIFETIME;
        }
        for _ in 0..CODES_PER_BOOT {
            codes.issue_at(now).unwrap();
            codes.charge_before_b(now).unwrap();
            now += CODE_LIFETIME;
        }
        assert!(matches!(codes.issue_at(now), Err(SessionError::BootLimit)));
    }

    #[test]
    fn code_expires_at_the_deadline_and_cannot_be_rotated_early() {
        let now = Instant::now();
        let mut codes = BootCodes::new(8).unwrap();
        assert_eq!(codes.issue_at(now).unwrap().digits().len(), 8);
        assert!(matches!(codes.issue_at(now), Err(SessionError::CodeActive)));
        assert_eq!(
            codes.charge_before_b(now + CODE_LIFETIME),
            Err(SessionError::CodeExpired)
        );
        assert!(codes.issue_at(now + CODE_LIFETIME).is_ok());
    }

    #[test]
    fn typed_budget_refuses_the_fourth_submission() {
        let mut budget = TypedAttempts::default();
        for _ in 0..TYPED_ATTEMPTS_PER_SETUP {
            budget.budget().charge().unwrap();
        }
        assert_eq!(budget.budget().charge(), Err(SessionError::SetupLimit));
    }

    #[test]
    fn stick_budget_refuses_the_fourth_attempt() {
        let mut budget = StickAttempts::default();
        for _ in 0..STICK_ATTEMPTS_PER_SETUP {
            budget.budget().charge().unwrap();
        }
        assert_eq!(budget.budget().charge(), Err(SessionError::SetupLimit));
    }
}

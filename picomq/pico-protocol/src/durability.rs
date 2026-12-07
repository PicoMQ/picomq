use std::str::FromStr;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Durability {
    #[default]
    Wal,
    Object,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("durability must be wal or object")]
pub struct UnknownDurability;

impl Durability {
    pub fn name(self) -> &'static str {
        match self {
            Self::Wal => "wal",
            Self::Object => "object",
        }
    }
}

impl FromStr for Durability {
    type Err = UnknownDurability;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            "wal" => Ok(Self::Wal),
            "object" => Ok(Self::Object),
            _ => Err(UnknownDurability),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_durability_is_parsed_from_its_own_name() {
        for durability in [Durability::Wal, Durability::Object] {
            assert_eq!(durability.name().parse(), Ok(durability));
        }
    }

    #[test]
    fn an_unknown_name_is_no_durability() {
        assert_eq!("disk".parse::<Durability>(), Err(UnknownDurability));
        assert_eq!("".parse::<Durability>(), Err(UnknownDurability));
    }

    #[test]
    fn the_default_is_the_wal() {
        assert_eq!(Durability::default(), Durability::Wal);
    }
}

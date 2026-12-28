pub const FAIR_USAGE_HALF_LIFE_SECONDS: i32 = 600;
pub const BACKGROUND_SHARE: f64 = 0.2;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ServiceClass {
    #[default]
    Interactive,
    Background,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct FairUsage {
    pub running: i32,
    pub seconds: f64,
}

impl FairUsage {
    pub fn add(&mut self, other: Self) {
        self.running += other.running;
        self.seconds += other.seconds;
    }
}

pub fn choose_class(
    capacity: i32,
    free: i32,
    interactive: FairUsage,
    background: FairUsage,
    waiting: impl Iterator<Item = ServiceClass>,
) -> Option<ServiceClass> {
    use ServiceClass::{Background, Interactive};

    let mut interactive_waiting = false;
    let mut background_waiting = false;
    for class in waiting {
        match class {
            Interactive => interactive_waiting = true,
            Background => background_waiting = true,
        }
        if interactive_waiting && background_waiting {
            break;
        }
    }
    if capacity <= 1 {
        return match (interactive_waiting, background_waiting) {
            (false, false) => None,
            (false, true) => Some(Background),
            (true, false) => Some(Interactive),
            (true, true) => {
                let total = interactive.seconds + background.seconds;
                if background.seconds < BACKGROUND_SHARE * total {
                    Some(Background)
                } else {
                    Some(Interactive)
                }
            }
        };
    }
    let reserved = (f64::from(capacity) * BACKGROUND_SHARE).floor().max(1.0);
    if background_waiting && f64::from(background.running) < reserved {
        Some(Background)
    } else if interactive_waiting {
        Some(Interactive)
    } else if background_waiting && free > 1 {
        Some(Background)
    } else {
        None
    }
}

#[cfg(test)]
mod tests;

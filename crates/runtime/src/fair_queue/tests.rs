use super::{
    FairUsage,
    ServiceClass::{Background, Interactive},
    choose_class,
};

#[test]
fn lends_idle_slots_until_only_the_interactive_slot_remains() {
    let idle = FairUsage::default();
    for running in 0..5 {
        let used = FairUsage {
            running,
            seconds: 0.0,
        };
        assert_eq!(
            choose_class(5, 5 - running, used, idle, [Interactive].into_iter()),
            Some(Interactive)
        );
        assert_eq!(
            choose_class(5, 5 - running, idle, used, [Background].into_iter()),
            (running < 4).then_some(Background)
        );
    }
}

#[test]
fn reserves_the_last_slot_only_after_meeting_the_background_share() {
    let two = FairUsage {
        running: 2,
        seconds: 0.0,
    };
    let four = FairUsage {
        running: 4,
        seconds: 0.0,
    };
    assert_eq!(choose_class(5, 1, two, two, [Background].into_iter()), None);
    assert_eq!(
        choose_class(5, 2, two, two, [Background].into_iter()),
        Some(Background)
    );
    assert_eq!(
        choose_class(
            5,
            1,
            four,
            FairUsage::default(),
            [Interactive, Background].into_iter()
        ),
        Some(Background)
    );
}

#[test]
fn a_single_slot_gives_background_one_fifth_of_busy_time_and_all_idle_time() {
    let mut interactive = FairUsage::default();
    let mut background = FairUsage::default();
    let mut background_turns = 0;
    for _ in 0..100 {
        match choose_class(
            1,
            1,
            interactive,
            background,
            [Interactive, Background].into_iter(),
        ) {
            Some(Interactive) => interactive.seconds += 10.0,
            Some(Background) => {
                background_turns += 1;
                background.seconds += 10.0;
            }
            None => panic!("both classes are waiting"),
        }
    }
    assert_eq!(background_turns, 20);
    assert_eq!(
        choose_class(1, 1, interactive, background, [Background].into_iter()),
        Some(Background)
    );
}

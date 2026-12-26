use super::*;

fn window(
    name: &str,
    hours: f64,
    headroom: f64,
    mean: f64,
    slack: f64,
    sd: f64,
    rate_sd: f64,
) -> RatedWindow {
    RatedWindow {
        position: WindowPosition {
            name: name.into(),
            duration_hours: hours,
            remaining_percent: headroom,
            committed_percent: 0.0,
            queued_percent: 0.0,
            hours_to_reset: Some(2.0),
            captured_at: None,
            resets_at: None,
            slack_mean: slack,
            slack_sd: sd,
        },
        mean_drain: mean,
        rate_log_sd: rate_sd,
    }
}

struct Random(u64);

impl Random {
    fn uniform(&mut self) -> f64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((z ^ (z >> 31)) >> 11) as f64 / (1u64 << 53) as f64
    }

    fn normal(&mut self) -> f64 {
        (-2.0 * (1.0 - self.uniform()).ln()).sqrt() * (std::f64::consts::TAU * self.uniform()).cos()
    }
}

fn near(actual: f64, expected: f64, tolerance: f64) {
    assert!(
        (actual - expected).abs() <= tolerance,
        "{actual} != {expected} ± {tolerance}"
    );
}

#[test]
fn closed_form_and_quadrature_agree_with_seeded_draws() {
    let mut rng = Random(0x4008);
    let windows = [
        window("week", 168.0, 11.0, 8.0, 5.0, 2.0, 0.0),
        window("session", 5.0, 30.0, 20.0, 13.0, 4.0, 0.55),
    ];
    let task_sd = 0.63;
    let predicted = window_quantities(&windows, task_sd).unwrap();
    let (_, fitting) = fitting_drain(&windows, task_sd, 1).unwrap();
    let mut sums = [[0.0; 2]; 2];
    let mut fit_count = 0.0;
    let mut fitting_draws = 0.0;
    let draws = 160_000;
    for _ in 0..draws {
        let task_z = rng.normal();
        let rate_z = rng.normal();
        let mut fit = true;
        let mut last = 0.0;
        for (window, values) in windows.iter().zip(&mut sums) {
            let d =
                (window.median_log_drain(task_sd) + task_sd * task_z + window.rate_log_sd * rate_z)
                    .exp();
            let slack =
                (window.position.slack_mean + window.position.slack_sd * rng.normal()).max(0.0);
            values[0] += d.min(slack) / window.mean_drain;
            values[1] += (d - window.position.headroom()).max(0.0) / window.mean_drain;
            fit &= d <= window.position.headroom();
            last = d;
        }
        if fit {
            fit_count += 1.0;
            fitting_draws += last;
        }
    }
    let n = f64::from(draws);
    let overflow = sums[0][1].max(sums[1][1]) / n;
    let recovered = (sums[0][0].min(sums[1][0]) / n).min(1.0 - overflow);
    near(predicted.overflow_share, overflow, 0.007);
    near(predicted.recovered_share, recovered, 0.007);
    near(predicted.p_fit, fit_count / n, 0.007);
    near(fitting, fitting_draws / n, 0.09);
}

#[test]
fn identical_windows_share_fit_and_unequal_rates_bind_in_task_units() {
    let week = window("week", 168.0, 10.0, 5.0, 7.0, 0.3, 0.2);
    let clone = RatedWindow {
        position: WindowPosition {
            name: "twin".into(),
            ..week.position.clone()
        },
        ..week.clone()
    };
    let session = window("session", 5.0, 20.0, 16.0, 19.0, 0.3, 0.0);
    let sole = window_quantities(std::slice::from_ref(&week), 0.6).unwrap();
    let duplicate = window_quantities(&[week.clone(), clone], 0.6).unwrap();
    assert_eq!(sole.p_fit, duplicate.p_fit);
    let both = window_quantities(&[week.clone(), session.clone()], 0.6).unwrap();
    assert_eq!(both.paid_mean_drain, week.mean_drain);
    assert!(both.p_fit < sole.p_fit);
    assert_eq!(both, window_quantities(&[session, week], 0.6).unwrap());
}

#[test]
fn deterministic_threshold_and_committed_and_waiting_drain() {
    let mut week = window("week", 168.0, 20.0, 10.0, 50.0, 0.0, 0.0);
    week.position.committed_percent = 10.0;
    let before = window_quantities(&[week.clone()], 0.0).unwrap();
    assert_eq!((before.p_fit, before.recovered_share), (1.0, 1.0));
    week.position.queued_percent = 5.0;
    let after = window_quantities(&[week], 0.0).unwrap();
    assert_eq!(
        (
            after.p_fit,
            after.recovered_share,
            after.overflow_share,
            after.displaced_share
        ),
        (0.0, 0.5, 0.5, 0.0)
    );
}

fn paid(q: WindowQuantities, rate: f64) -> BandOffer {
    BandOffer::Subscription {
        quantities: q,
        dollars_per_paid_percent: rate,
        basis: vec!["unmeasured: plan prior (12)".into()],
    }
}

fn metered(dollars: f64) -> BandOffer {
    BandOffer::Metered {
        dollars,
        basis: vec![],
    }
}

#[test]
fn continuous_monotone_recovery_and_share_partition() {
    let mut rng = Random(8877);
    for _ in 0..120 {
        let headroom = 2.0 + 25.0 * rng.uniform();
        let mean = 1.0 + 12.0 * rng.uniform();
        let task_sd = 0.05 + rng.uniform();
        let rate = 0.05 + rng.uniform();
        let mut previous = f64::INFINITY;
        for slack in -15..=25 {
            let q = window_quantities(
                &[window(
                    "week",
                    168.0,
                    headroom,
                    mean,
                    f64::from(slack),
                    0.2 + headroom / 12.0,
                    0.2,
                )],
                task_sd,
            )
            .unwrap();
            assert!(q.displaced_share >= 0.0);
            near(
                q.recovered_share + q.displaced_share + q.overflow_share,
                1.0,
                2e-15,
            );
            let offers = [paid(q, rate), metered(2.0)];
            let cost = solve_without_reprime(&offers)[0].dollars.unwrap();
            assert!(cost <= previous + 1e-10);
            assert!(previous.is_infinite() || previous - cost <= 2.0 / mean + rate + 1e-5);
            previous = cost;
        }
    }

    let mut previous = 2.0;
    for i in 0..=400 {
        let q = window_quantities(
            &[window(
                "week",
                168.0,
                100.0,
                3.0,
                f64::from(i) / 20.0 - 10.0,
                1.0,
                0.0,
            )],
            0.0,
        )
        .unwrap();
        let cost = solve_without_reprime(&[paid(q, 1.0), metered(2.0)])[0]
            .dollars
            .unwrap();
        assert!(previous - cost < 0.084);
        previous = cost;
    }
    assert!(previous < 0.0);
}

fn quantities(mean: f64, r: f64, o: f64, p_fit: f64) -> WindowQuantities {
    WindowQuantities {
        recovered_share: r,
        displaced_share: 1.0 - r - o,
        overflow_share: o,
        p_fit,
        paid_mean_drain: mean,
        binding: window("week", 168.0, 10.0, mean, 10.0, 1.0, 0.0).position,
    }
}

#[test]
fn band_residual_and_order_independence() {
    let a = paid(quantities(6.0, 0.5, 0.1, 0.8), 1.0);
    let b = paid(quantities(2.0, 0.0, 0.5, 0.1), 1.0);
    let c = metered(4.0);
    let prices = solve_without_reprime(&[a.clone(), b.clone(), c.clone()]);
    near(prices[0].dollars.unwrap(), -3.0, 1e-8);
    near(prices[1].dollars.unwrap(), 0.0, 1e-8);
    assert_eq!(prices[0].alternative, Some(1));
    assert_eq!(prices[1].alternative, Some(0));
    assert_eq!(prices[0].hold, 0.0);
    for (i, j) in [(0, 2), (1, 0), (2, 1)] {
        let permuted = solve_without_reprime(&[b.clone(), c.clone(), a.clone()]);
        near(
            prices[i].dollars.unwrap(),
            permuted[j].dollars.unwrap(),
            1e-8,
        );
    }
}

#[test]
fn reprime_uses_each_origins_context_at_the_selected_target() {
    let a = paid(quantities(2.0, 0.7, 0.1, 0.25), 1.0);
    let b = paid(quantities(2.0, 0.2, 0.1, 0.25), 1.0);
    let quotes = solve_band(
        &[a, b, metered(10.0)],
        &[
            vec![Some(5.0), Some(0.3), Some(4.0)],
            vec![Some(1.6), Some(8.0), Some(9.0)],
            vec![Some(0.0), Some(0.0), Some(0.0)],
        ],
    );
    assert_eq!(quotes[0].alternative, Some(1));
    assert_eq!(quotes[1].alternative, Some(0));
    near(quotes[0].reprime, 0.75 * 0.3, 1e-10);
    near(quotes[1].reprime, 0.75 * 1.6, 1e-10);

    let sole = paid(quantities(2.0, 0.0, 1.0, 0.0), 1.0);
    let reset = solve_band(std::slice::from_ref(&sole), &[vec![Some(0.75)]]);
    near(reset[0].dollars.unwrap(), 2.75, 1e-10);
    let missing = solve_band(std::slice::from_ref(&sole), &[vec![None]]);
    assert!(missing[0]
        .basis
        .iter()
        .any(|basis| basis.contains("re-prime valuation unavailable")));
    let terminal = solve_band(
        &[sole.clone(), sole],
        &[vec![Some(0.75), Some(1.0)], vec![Some(1.0), Some(0.25)]],
    );
    near(terminal[0].dollars.unwrap(), 2.75, 1e-10);
    near(terminal[1].dollars.unwrap(), 2.25, 1e-10);
}

#[test]
fn exhausted_offer_does_not_inherit_roomy_alternatives_recovery() {
    let mut exhausted = window("week", 168.0, 5.0, 10.0, 40.0, 0.0, 0.0);
    exhausted.position.committed_percent = 30.0;
    let roomy = window("week", 168.0, 90.0, 10.0, 40.0, 0.0, 0.0);
    let offers = [
        paid(window_quantities(&[exhausted], 0.0).unwrap(), 0.1),
        paid(window_quantities(&[roomy], 0.0).unwrap(), 0.1),
        metered(2.0),
    ];
    let zero_reprime = vec![vec![Some(0.0); 3]; 3];
    let quotes = solve_band(&offers, &zero_reprime);
    assert_eq!(quotes[0].alternative, Some(1));
    assert_eq!(quotes[0].p_fit, Some(0.0));
    assert_eq!(quotes[0].overflow, 0.0);
    assert_eq!(quotes[0].dollars, Some(0.0));
    assert_eq!(quotes[1].p_fit, Some(1.0));
    assert_eq!(quotes[1].dollars, Some(-1.0));
}

#[test]
fn near_singular_pair_solves_piecewise_and_singular_pair_exposes_terminal_basis() {
    let almost = paid(quantities(1.0, 0.01, 0.99, 0.0), 1.0);
    let quotes = solve_band(
        &[almost.clone(), almost],
        &[vec![Some(0.03); 2], vec![Some(0.03); 2]],
    );
    for quote in quotes {
        near(quote.dollars.unwrap(), 2.0, 1e-8);
        assert!(!quote
            .basis
            .iter()
            .any(|basis| basis.starts_with("solver fallback")));
    }

    let a = paid(quantities(2.0, 0.0, 1.0, 0.0), 1.0);
    let b = paid(quantities(3.0, 0.0, 1.0, 0.0), 1.0);
    let quotes = solve_without_reprime(&[a.clone(), b.clone()]);
    assert_eq!(quotes[0].dollars, Some(2.0));
    assert_eq!(quotes[1].dollars, Some(3.0));
    assert!(quotes[0]
        .basis
        .iter()
        .any(|s| s == "solver fallback: terminal reset valuation"));
    let quotes = solve_without_reprime(&[a, b, metered(5.0)]);
    assert_eq!(quotes[0].dollars, Some(5.0));
    assert!(quotes[0]
        .basis
        .iter()
        .any(|s| s == "solver fallback: terminal metered valuation"));
}

#[test]
fn invalid_and_unpriced_offers_do_not_serve_as_alternatives() {
    let q = quantities(7.0, 0.5, 0.2, 0.8);
    let quotes = solve_without_reprime(&[
        paid(q, 1.0),
        metered(f64::NAN),
        BandOffer::Unpriced {
            basis: vec!["window unfitted: Week".into()],
        },
    ]);
    assert_eq!(quotes[0].alternative, None);
    assert!(quotes[0]
        .basis
        .iter()
        .any(|s| s == "alternative: own reset valuation"));
    assert_eq!(quotes[1].dollars, None);
    assert_eq!(quotes[2].dollars, None);
    assert_eq!(quotes[2].basis, ["window unfitted: Week"]);
}

fn solve_without_reprime(offers: &[BandOffer]) -> Vec<EffectiveCost> {
    solve_band(offers, &[])
}

use cairn_common::executor_protocol::{
    StartTiming, WeightFetchSource, WeightReuseTotals, WeightSourceTotals,
};
use cairn_core::internal::orchestrator::inference_wording::*;

mod tests {
    use super::*;
    use cairn_common::executor_protocol::WeightTotals;

    #[test]
    fn a_start_names_its_engine_load_as_the_load_time_and_its_download_as_one_time() {
        let first = StartTiming {
            total_ms: 162_000,
            download_ms: 140_000,
            prepare_ms: 9_000,
            engine_load_ms: Some(13_000),
            weights: WeightTotals {
                transferred: 5_136_696_107,
                ..Default::default()
            },
            ..StartTiming::default()
        };
        assert_eq!(
            startup_phrase(162_000, Some(&first)),
            "engine load 13s (the load time: start to healthy with the weights already on the machines); \
             weight download 5.1 GB in 2m 20s, one-time: a first download onto the machines, not part of a load; \
             other preparation 9s; 2m 42s from start to healthy in all"
        );

        let reload = StartTiming {
            total_ms: 14_000,
            prepare_ms: 1_000,
            engine_load_ms: Some(13_000),
            weights: WeightTotals {
                cached: 5_136_696_107,
                ..Default::default()
            },
            ..StartTiming::default()
        };
        assert_eq!(
            startup_phrase(14_000, Some(&reload)),
            "engine load 13s (the load time: start to healthy with the weights already on the machines); \
             no weight download (5.1 GB already on the machines); other preparation 1s; 14s from start to healthy in all"
        );

        let peer = |files, bytes, ms| WeightSourceTotals {
            source: WeightFetchSource::Peer {
                holder: "local".into(),
            },
            files,
            bytes,
            ms,
        };
        let copied = StartTiming {
            total_ms: 140_000,
            download_ms: 125_000,
            prepare_ms: 2_000,
            engine_load_ms: Some(13_000),
            weights: WeightTotals {
                transferred: 28_600_000_000,
                files_fetched: 13,
                by_source: vec![peer(13, 28_600_000_000, 125_000)],
                ..Default::default()
            },
            ..StartTiming::default()
        };
        assert_eq!(
            startup_phrase(140_000, Some(&copied)),
            "engine load 13s (the load time: start to healthy with the weights already on the machines); \
             weights copied from local (13 files, 28.6 GB in 2m 5s, 228.8 MB/s), one-time: not part of a load; \
             other preparation 2s; 2m 20s from start to healthy in all"
        );

        let mixed = StartTiming {
            weights: WeightTotals {
                by_source: vec![
                    peer(12, 26_000_000_000, 110_000),
                    WeightSourceTotals {
                        source: WeightFetchSource::HuggingFace,
                        files: 1,
                        bytes: 2_600_000_000,
                        ms: 60_000,
                    },
                ],
                ..Default::default()
            },
            ..copied
        };
        assert!(startup_phrase(140_000, Some(&mixed)).contains(
            "weights copied from local (12 files, 26.0 GB in 1m 50s, 236.4 MB/s); \
             downloaded from Hugging Face (1 file, 2.6 GB in 1m 0s, 43.3 MB/s), one-time"
        ));

        let local = StartTiming {
            total_ms: 45_000,
            prepare_ms: 19_000,
            engine_load_ms: Some(26_000),
            weights: WeightTotals {
                cached: 220_062,
                reused: vec![WeightReuseTotals {
                    dir: "/Users/dev/models/Qwen4-35B-A3B-oQ4e-mtp".into(),
                    files: 7,
                    bytes: 35_215_477_491,
                    ms: 18_000,
                }],
                ..Default::default()
            },
            ..StartTiming::default()
        };
        assert_eq!(
            startup_phrase(45_000, Some(&local)),
            "engine load 26s (the load time: start to healthy with the weights already on the machines); \
             no weight download (reused 35.2 GB from /Users/dev/models/Qwen4-35B-A3B-oQ4e-mtp (7 files, verified and placed in 18s); 220.1 kB already in place); \
             other preparation 19s; 45s from start to healthy in all"
        );

        assert_eq!(
            startup_phrase(524_000, None),
            "8m 44s from start to healthy, not split into weight download and engine load, so not a load time"
        );
    }
}

use luggage_domain::{SearchFilters, SearchLimit, SearchMode, SourceType};

#[test]
fn validates_search_bounds_and_recording_intervals() {
    assert_eq!(SearchMode::default(), SearchMode::Hybrid);
    assert_eq!(SearchLimit::default().get(), 10);
    for invalid in [0, 51] {
        assert!(SearchLimit::new(invalid).is_none());
    }
    for (from, until) in [
        (Some(-1), None),
        (None, Some(0)),
        (Some(7), Some(7)),
        (Some(8), Some(7)),
    ] {
        assert_eq!(
            SearchFilters::new(None, None, from, until)
                .unwrap_err()
                .code
                .as_str(),
            "invalid_request"
        );
    }
    let filters = SearchFilters::new(None, Some(SourceType::Session), Some(7), Some(8)).unwrap();
    assert_eq!(
        (
            filters.source_type(),
            filters.recorded_from(),
            filters.recorded_until()
        ),
        (Some(SourceType::Session), Some(7), Some(8))
    );
}

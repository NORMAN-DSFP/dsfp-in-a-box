import pytest
from pydantic import ValidationError

import screening_service


def substance():
    return screening_service.SubstanceData(
        id="NS0001",
        name="Example",
        cas="1-00-0",
        smiles="C",
        lc_rti=500,
        model_coverage="covered",
        ionization="Positive",
        exp_records=[],
        mz=100.0,
        compound_mol="CH4",
        compound_adducts=["[M+H]+"],
        fragments=[50.0],
    )


def sample():
    return {
        "sample_id": 123,
        "collection_id": 10,
        "short_name": "Sample",
        "sample_type": "Water",
        "fullscan": [
            {
                "mz": 100.001,
                "lc_retention_index": 500,
                "peak_area": 42,
                "hrmsms_mz": [50.001],
                "hrmsms_int": [100],
            }
        ],
        "data_independent": [{"mz": []}],
    }


def test_direct_request_rejects_missing_fullscan():
    with pytest.raises(ValidationError):
        screening_service.DirectScreeningRequest(
            sample_data={"sample_id": 123},
            substances=[substance()],
        )


def test_direct_request_rejects_more_than_twenty_substances():
    with pytest.raises(ValidationError):
        screening_service.DirectScreeningRequest(
            sample_data=sample(),
            substances=[substance()] * 21,
        )

def test_direct_request_normalizes_numeric_strings_without_mutating_input():
    sample_data = sample()
    sample_data["fullscan"][0]["mz"] = "100.001"
    sample_data["fullscan"][0]["lc_retention_index"] = "500"
    request = screening_service.DirectScreeningRequest(
        sample_data=sample_data,
        substances=[substance()],
    )
    assert request.sample_data["fullscan"][0]["mz"] == 100.001
    assert request.sample_data["fullscan"][0]["lc_retention_index"] == 500.0
    assert sample_data["fullscan"][0]["lc_retention_index"] == "500"


@pytest.mark.parametrize("field,value", [
    ("mz", ""),
    ("mz", "not-a-number"),
    ("mz", True),
    ("mz", -1),
    ("lc_retention_index", "not-a-number"),
    ("lc_retention_index", "NaN"),
])
def test_direct_request_rejects_invalid_peak_numbers(field, value):
    sample_data = sample()
    sample_data["fullscan"][0][field] = value
    with pytest.raises(ValidationError):
        screening_service.DirectScreeningRequest(
            sample_data=sample_data,
            substances=[substance()],
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("missing", ["", None])
@pytest.mark.parametrize("coverage", ["covered", "experimental"])
async def test_missing_rti_is_reported_without_ignoring_the_filter(monkeypatch, missing, coverage):
    sample_data = sample()
    sample_data["fullscan"][0]["lc_retention_index"] = missing
    request = screening_service.DirectScreeningRequest(
        sample_data=sample_data,
        substances=[substance().model_copy(update={"model_coverage": coverage})],
    )

    async def unexpected(*args, **kwargs):
        raise AssertionError("Peaks without RTI cannot satisfy an RTI filter")

    monkeypatch.setattr(screening_service, "call_spectral_similarity", unexpected)
    monkeypatch.setattr(screening_service, "call_genform", unexpected)
    monkeypatch.setattr(screening_service, "call_semiquantification", unexpected)
    response = await screening_service.screen_sample_direct(request)
    assert response["success"] is True
    assert response["results"] == []
    assert len(response["warnings"]) == 1
    assert "1 sample peaks have no LC retention index" in response["warnings"][0]


@pytest.mark.asyncio
async def test_missing_rti_has_no_rti_score():
    sample_data = sample()
    sample_data["fullscan"][0]["lc_retention_index"] = None
    hits = screening_service.build_direct_primary_results(sample_data)
    assert await screening_service.calculate_rti_scores(hits, 500) == [None]


def test_build_direct_primary_results_uses_supplied_peaks():
    hits = screening_service.build_direct_primary_results(sample())

    assert hits[0]["_id"] == "123"
    assert "fullscan" not in hits[0]["_source"]
    assert hits[0]["_source"]["id"] == "123"
    inner_hits = hits[0]["inner_hits"]["fullscan"]["hits"]["hits"]
    assert inner_hits[0]["_source"]["peak_area"] == 42


@pytest.mark.asyncio
async def test_direct_endpoint_does_not_use_elasticsearch(monkeypatch):
    async def fail_get_sample_data(_sample_id):
        raise AssertionError("Elasticsearch sample lookup must not run")

    async def fail_get_substance_data(_substances):
        raise AssertionError("Elasticsearch compound lookup must not run")

    async def fake_process(
        request,
        sample_data,
        substances,
        primary_results,
        rti_bounds,
        fragment_data,
    ):
        assert sample_data["sample_id"] == 123
        assert substances[0].id == "NS0001"
        assert primary_results[0]["_id"] == "123"
        assert fragment_data[0]["_source"]["fullscan"][0]["peak_area"] == 42
        return [{"sample_id": 123, "substance_id": "NS0001"}]

    monkeypatch.setattr(screening_service, "get_sample_data", fail_get_sample_data)
    monkeypatch.setattr(screening_service, "get_substance_data", fail_get_substance_data)
    monkeypatch.setattr(screening_service, "process_results", fake_process)

    request = screening_service.DirectScreeningRequest(
        sample_data=sample(),
        substances=[substance()],
    )
    response = await screening_service.screen_sample_direct(request)

    assert response["success"] is True
    assert response["sample_id"] == "123"
    assert response["results"][0]["substance_id"] == "NS0001"


@pytest.mark.asyncio
@pytest.mark.parametrize("numeric_strings", [False, True])
async def test_processes_supplied_sample_peaks_without_elasticsearch(monkeypatch, numeric_strings):
    async def spectral(hits, selected_substance):
        return [0] * len(hits)

    async def genform(hits, selected_substance, tolerance):
        return {
            "isotopic_fit": [None] * len(hits),
            "molecular_formula_fit": [None] * len(hits),
        }

    async def semiquantification(hits, selected_substance):
        return [None] * len(hits)

    monkeypatch.setattr(screening_service, "call_spectral_similarity", spectral)
    monkeypatch.setattr(screening_service, "call_genform", genform)
    monkeypatch.setattr(screening_service, "call_semiquantification", semiquantification)

    sample_data = sample()
    if numeric_strings:
        sample_data["fullscan"][0]["mz"] = str(sample_data["fullscan"][0]["mz"])
        sample_data["fullscan"][0]["lc_retention_index"] = str(sample_data["fullscan"][0]["lc_retention_index"])
    request = screening_service.DirectScreeningRequest(
        sample_data=sample_data,
        substances=[substance()],
    )
    primary_results = screening_service.build_direct_primary_results(request.sample_data)
    fragment_data = [{"_id": "123", "_source": request.sample_data}]
    results = await screening_service.process_results(
        request,
        request.sample_data,
        request.substances,
        primary_results,
        request.rti_bounds,
        fragment_data,
    )

    assert len(results) == 1
    assert results[0]["matches"][0]["peak_area"] == 42
    assert results[0]["scores"]["fragments"] == 100
    assert results[0]["scores"]["rti"] == 100


@pytest.mark.asyncio
async def test_experimental_coverage_still_applies_legacy_rti_window(monkeypatch):
    selected_substance = substance().model_copy(update={"model_coverage": "experimental"})
    sample_data = sample()
    sample_data["fullscan"][0]["lc_retention_index"] = 900
    request = screening_service.DirectScreeningRequest(
        sample_data=sample_data,
        substances=[selected_substance],
    )

    async def unexpected(*args, **kwargs):
        raise AssertionError("Scoring services must not run when RTI does not match")

    monkeypatch.setattr(screening_service, "call_spectral_similarity", unexpected)
    monkeypatch.setattr(screening_service, "call_genform", unexpected)
    monkeypatch.setattr(screening_service, "call_semiquantification", unexpected)

    results = await screening_service.process_results(
        request,
        request.sample_data,
        request.substances,
        screening_service.build_direct_primary_results(request.sample_data),
        request.rti_bounds,
        [{"_id": "123", "_source": request.sample_data}],
    )

    assert results == []

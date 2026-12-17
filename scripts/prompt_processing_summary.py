import asyncio
import sys
import os
import lsst.daf.butler as dafButler
from datetime import date, timedelta
import requests

from queries import (
    count_alerts,
    get_alert_latency,
    get_ignored_event_count,
    get_next_visit_events,
    get_nvfo_groups,
    get_no_work_count_from_loki,
    get_df_from_loki,
)

# Instrument configuration
#
# ``detectors`` -- total number of detectors for the instrument
# ``off``       -- number of detectors that are known to be off and
#                  therefore should not be counted in expected totals
# ``survey``    -- default survey block associated with the instrument
INSTRUMENT_CONFIG = {
    "LSSTCam": {
        "detectors": 189,
        "off": 17,
        "survey": "BLOCK-430",
    },
    "LSSTComCam": {
        "detectors": 9,
        "off": 0,
        "survey": "BLOCK-320",
    },
    "LATISS": {
        "detectors": 1,
        "off": 0,
        "survey": "BLOCK-306",
    },
}


def make_summary_message(day_obs, instrument, survey=None):
    """Make Prompt Processing summary message for a night

    Parameters
    ----------
    day_obs : `str`
        day_obs in the format of YYYY-MM-DD.

    instrument : `str`
        Instrument name.

    survey : `str`
        Science program survey name.
    """

    output_lines = []

    day_obs_int = int(day_obs.replace("-", ""))

    butler_alias = "embargo"
    config = INSTRUMENT_CONFIG.get(instrument)
    if not config:
        raise KeyError(f"Unknown instrument: {instrument}")

    if survey is None:
        survey = config["survey"]
    next_visits, canceled_visits = asyncio.run(
        get_next_visit_events(day_obs, instrument, survey)
    )
    total_visit_count = len(next_visits)

    total_detectors = config["detectors"]
    off_detector = config["off"]
    active_detectors = total_detectors - off_detector
    expected_preprocessing = total_visit_count * active_detectors
    canceled_list = next_visits.index.intersection(
        canceled_visits.set_index("groupId").index
    ).tolist()
    if canceled_list:
        next_visits = next_visits.drop(canceled_list)
    butler_nocollection = dafButler.Butler(butler_alias)
    raw_exposures = butler_nocollection.query_dimension_records(
        "exposure",
        instrument=instrument,
        where=f"day_obs={day_obs_int} AND (exposure.can_see_sky or exposure.can_see_sky=NULL) AND exposure.observation_type='science'",
        explain=False,
        limit=None,
    )

    # Do not send message if there are no on-sky exposures.
    if len(raw_exposures) == 0:
        sys.exit(0)

    output_lines.append("Number of on-sky exposures: {:d}".format(len(raw_exposures)))

    raw_exposures = butler_nocollection.query_dimension_records(
        "exposure",
        instrument=instrument,
        where=f"day_obs=day_obs_int AND exposure.science_program IN (survey)",
        bind={"day_obs_int": day_obs_int, "survey": survey},
        explain=False,
        limit=None,
    )
    if len(raw_exposures) == 0:
        return ""
    groups = [r.group for r in raw_exposures]
    groups_without_events = set(groups) - set(next_visits.reset_index()["groupId"])

    expected = (len(raw_exposures) - len(groups_without_events)) * active_detectors
    duplicated_groups = set([group for group in groups if groups.count(group) > 1])

    raw_counts = count_datasets(
        butler_nocollection,
        "raw",
        f"{instrument}/raw/all",
        instrument=instrument,
        where=f"day_obs=day_obs_int AND exposure.science_program IN (survey) AND detector < {total_detectors}",
        bind={"day_obs_int": day_obs_int, "survey": survey},
    )
    output_lines.append(
        f"Number for {survey}: {len(next_visits)}/{total_visit_count} nextVisit, "
        f"{len(raw_exposures):d} raws ({raw_counts} images)"
    )
    if groups_without_events:
        output_lines.append(
            f"{len(groups_without_events)} raws had no nextVisit: {', '.join(groups_without_events)}"
        )
    if duplicated_groups:
        output_lines.append(
            f"{len(duplicated_groups)} groups had more than one exposure."
        )

    try:
        collections = butler_nocollection.collections.query(
            f"{instrument}/runs/prompt-{day_obs_int}", flatten_chains=True
        )
        runs = [
            col
            for col in collections
            if col.startswith(f"{instrument}/runs/prompt/{day_obs_int}")
        ]
    except dafButler.MissingCollectionError:
        output_lines.append(f"No output collection was found for {day_obs_int}")
        return "\n".join(output_lines)

    groups_nvfo = get_nvfo_groups(day_obs, survey)
    group_nvfo_missed = set(groups) - set(groups_nvfo)
    if group_nvfo_missed:
        output_lines.append(
            f"- {len(group_nvfo_missed)} raw groups were not received by NVFO"
            " (caveat: known to show false positive when Loki returns incomplete data)"
        )
        print(f"group_nvfo_missed: {group_nvfo_missed}")

    isr_counts, sfm_counts, dia_counts = count_pipeline_outputs(
        butler_nocollection,
        f"{instrument}/runs/prompt/{day_obs_int}",
        survey,
    )

    b = dafButler.Butler(butler_alias, collections=runs + [f"{instrument}/defaults"])

    log_visit_detector = set(
        [
            (x.dataId["exposure"], x.dataId["detector"])
            for x in b.query_datasets(
                "isr_log",
                where=f"exposure.science_program IN (survey)",
                bind={"survey": survey},
                limit=None,
                explain=False,
            )
        ]
    )
    missed = 0
    counted = len(group_nvfo_missed) * (total_detectors - off_detector)
    df = get_df_from_loki(
        day_obs,
        instrument=instrument,
        match_string='|= "Preprocessing pipeline successfully run."',
        match_string2=f' | json | survey="{survey}"',
    )
    output_lines.append(
        f"Number of expected preprocessing: {total_visit_count} nextVisits*({total_detectors}-{off_detector} detectors)={expected_preprocessing}. Successful: {len(df)}. "
    )
    missed = expected - len(log_visit_detector)

    count_ignored = get_ignored_event_count(day_obs, instrument)
    if count_ignored:
        output_lines.append(
            f"- {count_ignored} nextVisit messages were too old and ignored."
        )
    #return "\n".join(output_lines)
    errors = collect_loki_errors(day_obs, instrument, groups)

    df, count_total = errors["raw_timeout"]
    if count_total > 0:
        counted += len(df)
        output_lines.append(
            f"- {len(df)} unexpected raw timeout ({count_total} total including raws not received)."
        )

    df, count_total = errors["mwi_connection"]
    if count_total > 0:
        counted += len(df)
        output_lines.append(
            f"- {len(df)} failure in instantiating MWI central butler connection ({count_total} total including raws not received)."
        )

    df, count_total = errors["prep_butler"]
    if count_total > 0:
        counted += len(df)
        output_lines.append(
            f"- {len(df)} failure in prep_butler ({count_total} total including raws not received)."
        )
        lines = _count_messages(
            df,
            [
                "botocore.exceptions.ClientError",
                "SSL SYSCALL error: EOF detected",
                "SSL connection has been closed unexpectedly",
                "server closed the connection unexpectedly",
                "MissingCollectionError",
                "s3transfer.exceptions.RetriesExceededError",
            ],
        )
        if lines:
            output_lines.extend(lines)

    df, count_total = errors["cassandra"]
    if count_total > 0:
        output_lines.append(
            f"- {len(df)} loadDiaCatalogs errors from cassandra ({count_total} total including raws not received)."
        )
        lines = _count_messages(
            df,
            [
                "cassandra.ReadFailure: Error from server",
                "cassandra.ReadTimeout: Error from server",
                "cassandra.OperationTimedOut",
                "cassandra.cluster.NoHostAvailable",
                "TimeoutInterrupt",
            ],
        )
        if lines:
            output_lines.extend(lines)

    df, count_total = errors["mpSkyEphemerisQuery"]
    if count_total > 0:
        output_lines.append(f"- {len(df)} failed mpSkyEphemerisQuery.")
        lines = _count_messages(
            df,
            [
                "Query to the remote ephemerides service failed",  # NoWorkFound
            ],
        )
        if lines:
            output_lines.extend(lines)

    df, _ = errors["microservice_timeout"]
    if len(df) > 0:
        output_lines.append(f"- {len(df)} Timed out connecting to raw microservice.")

    output_lines.append(
        f"Number of expected processing: ({len(raw_exposures)}-{len(groups_without_events)}) raws*({total_detectors}-{off_detector} detectors)={expected:d}. Missed {missed}"
    )

    df, _ = errors["json_sidecar"]
    if not df.empty:
        counted += len(df)
        output_lines.append(f"- {len(df)} failure in retrieving json sidecar.")

    df, count_total = errors["json_load"]
    if count_total > 0:
        counted += len(df)
        output_lines.append(f"- {len(df)} failure in loading json sidecar.")
        lines = _count_messages(
            df,
            [
                "botocore.exceptions.ClientError",
            ],
        )
        if lines:
            output_lines.extend(lines)

    df, _ = errors["unprocessable"]
    if not df.empty:
        counted += len(df)
        output_lines.append(
            f"- {len(df)} rejected as unprocessable, e.g. sky rotation mismatch or missing md."
        )

    df, _ = errors["no_pipeline"]
    if not df.empty:
        counted += len(df)
        output_lines.append(
            f"- {len(df)} NoGoodPipelinesError: {df.reset_index()['group'].unique().tolist()}"
        )

    df, count_total = errors["ingest_image"]
    if count_total > 0:
        counted += len(df)
        output_lines.append(f"- {len(df)} failed in ingest_image")
        lines = _count_messages(
            df,
            [
                "botocore.exceptions.ClientError",
            ],
        )
        if lines:
            output_lines.extend(lines)

    df, _ = errors["timeout_interrupt"]
    if not df.empty:
        counted += len(df)
        output_lines.append(
            f"- {len(df)} timeout interrupted; some might have finished."
        )
        lines = _count_messages(
            df,
            [
                "prep_butler",
                "consumer.consume",
                "RetriableError: Processing timed out",
                "NonRetriableError: APDB modified",
                "mwi.export_outputs",
            ],
        )
        if lines:
            output_lines.extend(lines)

    if missed - counted >= 0:
        output_lines.append(f"- {missed - counted} unspecified")

    # analyzePreliminarySummaryStats uses preliminary_visit_image
    sfm_output_subset_visit_detector = set(
        [
            (x.dataId["visit"], x.dataId["detector"])
            for x in butler_nocollection.query_datasets(
                "analyzePreliminarySummaryStats_log",
                collections=f"{instrument}/runs/prompt/{day_obs_int}/ApPipe*",
                where=f"exposure.science_program IN (survey)",
                bind={"survey": survey},
                find_first=False,
                explain=False,
                limit=None,
            )
        ]
    )

    dia_visit_detector = set(
        [
            (x.dataId["visit"], x.dataId["detector"])
            for x in b.query_datasets(
                "dia_source_apdb",
                where=f"exposure.science_program IN (survey)",
                bind={"survey": survey},
                explain=False,
                limit=None,
            )
        ]
    )
    count_no_work1, count_no_work2 = get_no_work_count_from_loki(
        day_obs,
        "associateApdb",
        survey,
        visit_detector=sfm_output_subset_visit_detector,
    )
    count_no_apdb = count_no_work1 + count_no_work2
    count_failed = dia_counts - len(dia_visit_detector) - count_no_apdb
    # Add those that associateApdb_log reports as failures despite having produced
    # dia_visit_detector output. The main case is PostApdbUpdateError, which aborts
    # AFTER writing the APDB/DIA output, so the (visit, detector) is present in
    # dia_visit_detector and is otherwise miscounted as passed above. Any associateApdb
    # quantum whose log carries an ERROR-level record (levelno > 30) but still wrote
    # output is counted here.
    associateApdb_failed_visit_detector = {
        (ref.dataId["visit"], ref.dataId["detector"])
        for ref in b.query_datasets(
            "associateApdb_log",
            where="exposure.science_program IN (survey)",
            bind={"survey": survey},
            explain=False,
            limit=None,
        )
        if any(rec.levelno > 30 for rec in b.get(ref))
    }
    count_failed_extra = len(associateApdb_failed_visit_detector & dia_visit_detector)
    output_lines.extend(
        [
            f"Number of main pipeline runs with outputs: {len(log_visit_detector)} total",
            f"- Isr: {isr_counts}",
            f"- SingleFrame: {sfm_counts}",
        ]
    )
    output_lines.append(
            "- ApPipe: {:d}, {:d}+{:d}(no-work)+{:d}(no-work)={:d} passed DIA, {:d}+{:d} failed".format(
            dia_counts,
            len(dia_visit_detector),
            count_no_work1,
            count_no_work2,
            len(dia_visit_detector) + count_no_apdb,
            count_failed,
            count_failed_extra,
        )
    )
    if count_failed_extra:
        output_lines.append(
            f"  - {count_failed_extra} associateApdb wrote output but failed."
        )
    count_failed_sfm = dia_counts - len(sfm_output_subset_visit_detector)
    if sfm_output_subset_visit_detector:
        output_lines.append(f"  - {count_failed_sfm} failed at single frame stage")

    isr_outputs = count_datasets(
        b,
        "calibrateImage_log",  # this misses ISR-only
        runs,
        where=f"exposure.science_program IN (survey)",
        bind={"survey": survey},
    )
    output_lines.append("Tasks")
    output_lines.append(
        "- isr: {:d} attempts with outputs, {:d} passed not including {:d} ISR-only attempts.".format(
            isr_counts + sfm_counts + dia_counts, isr_outputs, isr_counts
        )
    )

    sfm_outputs = count_datasets(
        b,
        "analyzePreliminarySummaryStats_log",
        runs,
        where=f"exposure.science_program IN (survey)",
        bind={"survey": survey},
    )
    count_failed = sfm_counts + dia_counts - sfm_outputs
    output_lines.append(
        "- calibrateImage: {:d} attempts with outputs, {:d} passed, {:d} failed.".format(
            sfm_counts + dia_counts, sfm_outputs, count_failed
        )
    )
    count, lines = count_recurrent_pipeline_errors(
        b, survey, "calibrateImage", False, instrument
    )
    output_lines.extend(lines)
    if count_failed - count > 0:
        output_lines.append(f"    {count_failed - count} unspecified")

    # These tasks are run in SingleFrame pipeline only.
    count_next = count_datasets(
        b,
        "associateSolarSystemDirectSource_log",
        runs,
        where=f"exposure.science_program IN (survey)",
        bind={"survey": survey},
    ) - count_datasets(
        b,
        "analyzeUnassociatedDirectSolarSystemObjectTable_log",
        runs,
        where=f"exposure.science_program IN (survey)",
        bind={"survey": survey},
    )
    if sfm_counts > dia_counts and count_next > 0:
        count, lines = count_recurrent_pipeline_errors(
            b,
            survey,
            "associateSolarSystemDirectSource",
        )
        if lines:
            output_lines.extend(lines)

    count_failed = (
        dia_counts - len(dia_visit_detector) - count_no_apdb - count_failed_sfm
    )
    if dia_counts > 0:
        count, lines = count_recurrent_pipeline_errors(b, survey, "subtractImages")
        output_lines.extend(lines)
        count_failed -= count
        count, lines = count_recurrent_pipeline_errors(
            b,
            survey,
            "buildTemplate",
        )
        output_lines.extend(lines)
        count_failed -= count
        count, lines = count_recurrent_pipeline_errors(
            b,
            survey,
            "detectAndMeasureDiaSource",
        )
        output_lines.extend(lines)
        count_failed -= count
        count, lines = count_recurrent_pipeline_errors(
            b,
            survey,
            "associateApdb",
        )
        output_lines.extend(lines)
        count_failed -= count
        if count_failed > 0:
            output_lines.append(f"    {count_failed} unspecified")

    output_lines.append(
        f"<https://usdf-rsp.slac.stanford.edu/times-square/|Times Square>"
    )
    """
    output_lines.append(
        f"<https://usdf-rsp.slac.stanford.edu/times-square/github/lsst-dm/vv-team-notebooks/PREOPS-prompt-error-msgs?day_obs={day_obs}&instrument={instrument}&ts_hide_code=1&survey={survey}|Full Error Log>"
    )

    output_lines.append(
        f"<https://usdf-rsp.slac.stanford.edu/times-square/github/lsst-sqre/times-square-usdf/prompt-processing/groups?date={day_obs}&instrument={instrument}&survey={survey}&mode=DEBUG&ts_hide_code=1|Timing plots>"
    )
    """

    df, count_total = errors["provenance_gathering"]
    if count_total > 0:
        counted += len(df)
        output_lines.append(f"- {len(df)} RuntimeError in provenance gathering")
        lines = _count_messages(
            df,
            [
                "ApPipe",
            ],
        )
        if lines:
            output_lines.extend(lines)

    df, count_total = errors["broker_transport"]
    if count_total > 0:
        counted += len(df)
        output_lines.append(f"- {len(df)} Broker transport failure")

    df, _ = errors["export_outputs"]
    if not df.empty:
        output_lines.append(f"- {len(df)} failure in export_outputs.")
        output_lines.append(f"  (Partial export may be incorrectly counted as success)")

        lines = _count_messages(
            df,
            [
                "botocore.exceptions.ClientError",
                "SSL SYSCALL error: EOF detected",
                "SSL connection has been closed unexpectedly",
                "server closed the connection unexpectedly",
                "psycopg2.errors.UniqueViolation",
                "s3transfer.exceptions.RetriesExceededError",
                "TimeoutInterrupt",
            ],
        )
        if lines:
            output_lines.extend(lines)

    df, count_total = errors["sasquatch"]
    if count_total > 0:
        output_lines.append(f"- {len(df)} SasquatchDispatchFailure.")

    df, count_total = errors["sigterm"]
    if count_total > 0:
        output_lines.append(
            f"- At least {len(df)} had SIGTERM ({count_total} total including raws not received)."
        )

    return "\n".join(output_lines)


def count_datasets(butler, dataset_type, collections, **kwargs):
    try:
        refs = butler.query_datasets(
            dataset_type,
            collections=collections,
            find_first=False,
            explain=False,
            limit=None,
            **kwargs,
        )
    except dafButler.MissingCollectionError:
        return 0
    return len(refs)


def count_pipeline_outputs(butler, collection_prefix, survey):
    """Count pipeline log datasets for ISR, SingleFrame and ApPipe.

    Parameters
    ----------
    butler : `lsst.daf.butler.Butler`
        Butler instance pointing at the repo.
    collection_prefix : `str`
        Prefix of the output RUN collections for the day.
    survey : `str`
        Imaging survey name used to filter datasets.

    Returns
    -------
    isr_counts, sfm_counts, dia_counts: `int`
        Counts of isr, singleFrame, and ApPipe pipeline runs based on the
        number of datasets found in each output collection.
    """

    isr_counts = count_datasets(
        butler,
        "isr_log",
        f"{collection_prefix}/Isr/*",
        where=f"exposure.science_program IN (survey)",
        bind={"survey": survey},
    )

    sfm_counts = count_datasets(
        butler,
        "isr_log",
        f"{collection_prefix}/SingleFrame*",
        where=f"exposure.science_program IN (survey)",
        bind={"survey": survey},
    )

    dia_counts = count_datasets(
        butler,
        "isr_log",
        f"{collection_prefix}/ApPipe*",
        where=f"exposure.science_program IN (survey)",
        bind={"survey": survey},
    )

    return isr_counts, sfm_counts, dia_counts


def collect_loki_errors(day_obs, instrument, groups):
    """Gather Loki error statistics for an observation day.

    Parameters
    ----------
    day_obs : `str`
        Observation day in ``YYYY-MM-DD`` format.
    instrument : `str`
        Instrument name.
    groups : iterable
        Groups to keep after filtering.

    Returns
    -------
    errors : `dict`
        Mapping from error category name to a tuple of ``(DataFrame, total)``
        returned by ``_get_filtered_loki_df``.
    """

    queries = {
        "raw_timeout": {
            "match_string": '|= "Timed out waiting for image"',
            "match_string2": '|= "Processing failed"',
        },
        "mwi_connection": {
            "match_string": '|= "MiddlewareInterface(_get_read_butler()"',
            "match_string2": '|= "Processing failed"',
        },
        "prep_butler": {
            "match_string": '|= "prep_butler"',
            "match_string2": '|= "Processing failed"',
        },
        "cassandra": {
            "match_string": '|= "loadDiaCatalogs" |= "cassandra"',
            "match_string2": '| json | level="ERROR" | name!= "lsst.dax.apdb.cassandra.cassandra_utils" | name!= "cassandra.cluster"',
        },
        "mpSkyEphemerisQuery": {
            "match_string": '|= "ask \'mpSkyEphemerisQuery\'" |= "failed"',
            "match_string2": "",
        },
        "microservice_timeout": {
            "match_string": '|= "Timed out connecting to raw microservice"',
            "match_string2": '| json | level="ERROR"',
        },
        "json_sidecar": {
            "match_string": '|= "RuntimeError: Unable to retrieve JSON sidecar"',
            "match_string2": '|= "Processing failed"',
        },
        "json_load": {
            "match_string": '|= "get_group_id_from_oid" |= "json.load"',
            "match_string2": '|= "Processing failed"',
        },
        "unprocessable": {
            "match_string": '|= "RuntimeError: All images rejected as unprocessable"',
            "match_string2": '|= "Processing failed"',
        },
        "ingest_image": {
            "match_string": '|= "mwi.ingest_image" |= "ingester"',
            "match_string2": '|= "Processing failed"',
        },
        "no_pipeline": {
            "match_string": '|= "NoGoodPipelinesError: No main pipeline graph could be built"',
            "match_string2": '|= "Processing failed"',
        },
        "timeout_interrupt": {
            "match_string": '|= "activator.exception.TimeoutInterrupt"',
            "match_string2": '|= "Processing failed"',
        },
        "provenance_gathering": {
            "match_string": '|= "write_quantum_provenance" |= "RuntimeError"',
            "match_string2": '|= "Processing failed"',
        },
        "broker_transport": {
            "match_string": '|= "Broker transport failure" |= "alertPackager"',
            "match_string2": '|= "associateApdb"',
        },
        "export_outputs": {
            "match_string": '|= "export_outputs"',
            "match_string2": '|= "failed" | json | level="ERROR"',
        },
        "sigterm": {
            "match_string": '|= "Signal SIGTERM detected, cleaning up and shutting down."',
            "match_string2": "",
        },
        "sasquatch": {
            "match_string": '|= "SasquatchDispatchFailure" |= "Failed to upload" |= "metric"',
            "match_string2": ' | json | level="ERROR"',
        },
    }

    errors = {}
    for name, params in queries.items():
        df, total = _get_filtered_loki_df(
            day_obs,
            instrument,
            groups,
            params["match_string"],
            params.get("match_string2", '| json | level="ERROR"'),
        )
        errors[name] = (df, total)

    return errors


def _get_filtered_loki_df(
    day_obs, instrument, groups, match_string, match_string2='|= "Processing failed"'
):
    """Query Loki and filter by instrument and group.

    Parameters
    ----------
    day_obs : `str`
        Observation day in ``YYYY-MM-DD`` format.
    instrument : `str`
        Instrument name.
    groups : iterable
        Groups to keep after filtering.
    match_string, match_string2 : `str`, optional
        Search strings passed to ``get_df_from_loki``.

    Returns
    -------
    df : `pandas.DataFrame`
        Filtered DataFrame indexed by group and detector.
    count_total : `int`
        Number of log records before filtering.
    """
    df = get_df_from_loki(
        day_obs,
        instrument=instrument,
        match_string=match_string,
        match_string2=match_string2,
    )
    count_total = len(df)
    df = df[(df["instrument"] == instrument) & (df["group"].isin(groups))].set_index(
        ["group", "detector"]
    )
    return df, count_total


RECURRENT_ERRORS_BY_TASK = {
    "calibrateImage": [
        "Exception AllCentroidsFlaggedError",
        "Exception BadAstrometryFit: Poor quality astrometric fit",
        "Exception IndexError: arrays used as indices must be of integer (or boolean) type",
        "Exception MatcherError",
        "Exception MatcherFailure: No matches found",
        "Exception MatcherFailure: No matched reference stars with valid fluxes",
        "Exception MatcherFailure: No matches to use for photocal",
        "Exception MatcherFailure: Not enough catalog objects",
        "Exception MatcherFailure: Not enough refcat objects",
        "Exception MeasureApCorrError: Unable to measure aperture correction",
        "Exception NonfinitePsfShapeError: Failed to determine PSF",
        "Exception NoPsfStarsToStarsMatchError",
        "Exception NormalizedCalibrationFluxError",
        "Exception NoStarsForShapeletsError",
        "Exception ObjectSizeNoGoodSourcesError",
        "Exception ObjectSizeNoSourcesError",
        "Exception PsfexNoGoodStarsError",
        "Exception PsfexTooFewGoodStarsError",
        "Exception TooManyCosmicRays",
        "Exception TooManyMaskedPixelsError",
        "No valid points to fit. Variance is likely zero",
        "Schema for Source must contain at least the keys defined by getMinimalSchema",  # DM-53200
        "Processing timed out",
    ],
    "associateSolarSystemDirectSource": [
        "Exception ValueError: data must be finite, check for nan or inf values",
        "Exception KeyError: 'diaSourceId'",
        "Processing timed out",
    ],
    "buildTemplate": [
        "Exception TooManyMaskedPixelsError",
        "Exception ValueError: Unable to compute PSF FWHM",
        "Processing timed out",
    ],
    "subtractImages": [
        "Exception InsufficientKernelSourcesError",
        "Exception NoKernelCandidatesError",
        "RuntimeError: Cannot compute PSF matching kernel: too few sources selected",
        "RuntimeError: No good PSF candidates to pass to PSFEx",
        "RuntimeError: No good kernel candidates available",
        "RuntimeError: No objects passed our cuts for consideration as psf stars",
        "Unable to determine kernel sum; 0 candidates",
        "Could not compute LinearTransform inverse",
        "Processing timed out",
    ],
    "detectAndMeasureDiaSource": [
        "Exception BadSubtractionError",
        "Exception NoDiaSourcesError",
        "Exception TooManyCosmicRays",
        "Exception ValueError: RANSAC could not find a valid consensus set",  # DM-52291
        "Processing timed out",
    ],
    "associateApdb": [
        "Exception TooManyDiaObjectsError",
        "Exception ValueError",
        'Arguments "names" and "dtype" must match number of columns',  # DM-53600
        "Exception OperationTimedOut",
        "Exception WriteTimeout",
        "Exception NoHostAvailable",
        "Processing timed out",
    ],
}


def count_recurrent_pipeline_errors(
    butler, survey, task, header=True, instrument="LSSTCam"
):
    where = f"visit.science_program='{survey}'AND instrument='{instrument}'"
    # with open("error_config.yaml") as f:
    #    RECURRENT_ERRORS_BY_TASK = yaml.safe_load(f)
    recurrent_errors = RECURRENT_ERRORS_BY_TASK.get(task, [])
    refs = butler.query_datasets(
        f"{task}_log",
        where=where,
        explain=False,
        limit=None,
    )
    visit_errors = []
    for ref in refs:
        log_messages = butler.get(ref)
        errors = [msg for msg in log_messages if msg.levelno > 30]
        visit_errors.extend(errors)
    lines = []
    total_count = 0
    for err in recurrent_errors:
        count = _count_error(err, visit_errors)
        if count:
            lines.append(f"    - {count} {err}")
            total_count += count
    if lines:
        lines.insert(0, f"    Among {task} errors, {total_count} were")
        if header:
            lines.insert(0, f"- {task}:")
    return total_count, lines


def _count_error(errMsg, visit_errors):
    return len([_.message for _ in visit_errors if errMsg in _.message])


def _count_messages(df, messages):
    lines = []
    for msg in messages:
        sub_df = df[df["message"].str.contains(msg, na=False)]
        if not sub_df.empty:
            lines.append(f"  - {len(sub_df)}: {msg}.")
    return lines


if __name__ == "__main__":
    instrument = os.getenv("INSTRUMENT")
    if not instrument:
        instrument = "LSSTCam"
    webhook = "SLACK_WEBHOOK_URL_" + instrument.upper()
    url = os.getenv(webhook)

    day_obs = date.today() - timedelta(days=1)
    day_obs_string = day_obs.strftime("%Y-%m-%d")
    output_message = (
        f":clamps: *{instrument} {day_obs.strftime('%A %Y-%m-%d')}* :clamps: \n"
    )

    blocks = [
        "BLOCK-365",
        "BLOCK-407",
        "BLOCK-408",
        "BLOCK-416",
        "BLOCK-417",
        "BLOCK-419",
        "BLOCK-421",
        "BLOCK-430",
        "BLOCK-T698",
        "BLOCK-T703",
        "BLOCK-T704",
        "BLOCK-T706",
    ]
    for block in blocks:
        summary = make_summary_message(day_obs_string, instrument, block)
        if summary:
            output_message += f"\n*{block}*\n{summary}"

    number_alerts = count_alerts(day_obs_string)
    if number_alerts:
        output_message += f"\n\nNumber of alerts: {number_alerts}"
    alert_latency, count = asyncio.run(get_alert_latency(day_obs_string, instrument))
    if count > 0:
        output_message += f"\n- Median alert latency: {alert_latency:.1f} seconds ({count} metric records)"

    if not url:
        print(f"Must set environment variable {webhook} in order to post")
        print("Message: ")
        print(output_message)
        sys.exit(1)

    res = requests.post(
        url, headers={"Content-Type": "application/json"}, json={"text": output_message}
    )

    if res.status_code != 200:
        print("Failed to send message")
        print(res)

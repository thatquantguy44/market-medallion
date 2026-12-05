"""Capture-cutoff bound threshold records read in one coherent transaction."""

from market_data_pipeline.pipelines.reg_sho_thresholds.episodes import derive_episodes
from market_data_pipeline.pipelines.reg_sho_thresholds.research_export import _episode_table
from market_data_pipeline.pipelines.reg_sho_thresholds.storage import storage_schemas
from market_data_pipeline.shared.exports import deliver


def tables(config, result, warehouse, captured_at):
    with warehouse.transaction():
        if warehouse.backend == "postgres":
            warehouse.connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        cutoff = dict(as_of=captured_at, as_of_sequence=result["capture_sequence"])
        membership = warehouse.select_membership(include_withdrawn=False, **cutoff)
        coverage = warehouse.select_coverage(**cutoff)
    dates = sorted(
        {p.list_date for p in config.partitions.values()} | {r["list_date"] for r in coverage}
    )
    episodes = derive_episodes(membership, coverage, dates)
    schemas = storage_schemas()
    return dict(
        membership=schemas["membership"].arrow_table(membership),
        coverage=schemas["coverage"].arrow_table(coverage),
        episodes=_episode_table(episodes),
    ), dict(
        dataset="reg-sho-thresholds",
        knowledge_basis="OBSERVED_AS_OF",
        run_id=result["run_id"],
        capture_sequence=result["capture_sequence"],
        capture_cutoff=captured_at,
        calendar_basis="configured-and-observed-list-dates/1",
        unit="list membership",
        missing_list_behavior="UNKNOWN_NOT_EMPTY",
        episode_exit_requires_next_complete_expected_date=True,
        identity_basis="provider-market-native-symbol-rule-family",
        sources=[
            dict(
                provider=provider,
                market=market,
                source_page=(
                    "https://www.nasdaqtrader.com/Trader.aspx?id=RegSHOThreshold"
                    if provider == "nasdaq"
                    else "https://www.nyse.com/regulation/regulation-sho"
                ),
            )
            for provider, market in sorted({(r["provider"], r["market"]) for r in coverage})
        ],
    )


def after_run(result, config, *, warehouse, captured_at):
    if result["status"] != "SUCCEEDED":
        return result
    return deliver(
        result,
        config.exports,
        pipeline="reg-sho-thresholds",
        root=config.root,
        load_tables=lambda: tables(config, result, warehouse, captured_at),
    )

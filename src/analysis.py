"""Analysis functions for Pokémon meta-game data."""

import pandas as pd

from src.logger_utils import add_context, get_logger


def aggregate_matchup_data(dfs: list[pd.DataFrame]) -> pd.DataFrame:
    """Combines multiple time slices into one aggregate summary."""
    if not dfs:
        return pd.DataFrame()

    aggregated_df = pd.concat(dfs, ignore_index=True)
    # Group by matchup and sum the wins/totals
    return aggregated_df.groupby(["deck1", "deck2"]).sum().reset_index()


def run_power_analysis(df, title="FINAL POWER RANKINGS"):
    """Executes the iterative power ranking algorithm.

    Logs the result and returns the ranking table as a string.

    Args:
        df: A pandas DataFrame containing the matchup data.
        title: Title of the analysis (default is "FINAL POWER RANKINGS").

    Returns:
        A string representation of the power rankings table.
    """
    logger = get_logger()
    if df.empty:
        logger.warning(f"Skipping analysis for '{title}' due to no data.")
        add_context(power_analysis_empty_data=True)
        return None  # Return None if no data

    all_decks = pd.unique(df[["deck1", "deck2"]].values.ravel("K"))
    power_scores = pd.Series(1.0, index=all_decks)

    # --- Iterative Calculation ---
    for i in range(20):
        df["opponent_power"] = df["deck2"].map(power_scores)
        df["power_wins"] = df["wins"] * df["opponent_power"]
        df["power_total"] = df["total"] * df["opponent_power"]

        power_wins_sum = df.groupby("deck1")["power_wins"].sum()
        power_total_sum = df.groupby("deck1")["power_total"].sum()

        new_power_scores = power_wins_sum / power_total_sum
        new_power_scores = new_power_scores.reindex(all_decks).fillna(0)

        if new_power_scores.sum() == 0:
            power_scores = new_power_scores
            break
        power_scores = new_power_scores / new_power_scores.sum()
        logger.debug(f"Iteration {i + 1} complete for '{title}'.")

    # --- Final Output ---
    summary_df = pd.DataFrame(index=all_decks)
    summary_df["power_rank_score"] = (power_scores * 1000).round(2)
    summary_df = summary_df.sort_values(by="power_rank_score", ascending=False)

    table_string = summary_df.head(15).to_string()

    logger.info(f"\n{'=' * 50}\n {title}\n{'=' * 50}\n{table_string}\n")

    add_context(
        power_analysis_decks_analyzed=len(all_decks),
        power_analysis_iterations=20,
    )

    return table_string

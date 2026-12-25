from pyspark.sql import DataFrame

from src.utils.logger import get_logger
from src.silver.referential_integrity import (
    validate_referential_integrity
)


logger = get_logger(__name__)


def process_relationships(
    df: DataFrame,
    dataset_name: str,
    dataset_config: dict,
    parent_datasets: dict[str, DataFrame]
) -> tuple[DataFrame, dict[str, DataFrame], dict]:

    quarantine = {}
    metrics = {}

    input_records = df.count()

    foreign_keys = dataset_config.get(
        "foreign_keys", []
    )

    # Fast path: No foreign key validation required
    if not foreign_keys:

        metrics["relationship_input_records"] = input_records
        metrics["referential_integrity_failures"] = 0
        metrics["valid_records"] = input_records

        logger.info(
            "FK validation skipped | dataset=%s | "
            "reason=no_foreign_keys",
            dataset_name
        )

        return df, quarantine, metrics

    total_invalid = 0

    for index, relationship in enumerate(foreign_keys):

        parent_name = relationship["parent_dataset"]

        if parent_name not in parent_datasets:
            raise ValueError(
                f"Parent dataset unavailable: "
                f"{parent_name} for {dataset_name}"
            )

        parent_df = parent_datasets[parent_name]

        df, invalid_df = validate_referential_integrity(
            child_df=df,
            parent_df=parent_df,
            foreign_keys=relationship["child_columns"],
            parent_keys=relationship["parent_columns"]
        )

        reason = f"foreign_key_{parent_name}_{index}"

        quarantine[reason] = invalid_df

        invalid_count = invalid_df.count()

        metrics[reason] = invalid_count

        total_invalid += invalid_count

        logger.info(
            "FK validation | child=%s | parent=%s | invalid=%s",
            dataset_name,
            parent_name,
            invalid_count
        )

    valid_records = df.count()

    metrics["relationship_input_records"] = input_records
    metrics["referential_integrity_failures"] = total_invalid
    metrics["valid_records"] = valid_records

    if input_records != valid_records + total_invalid:

        raise RuntimeError(
            f"Relationship reconciliation failed: "
            f"{dataset_name}"
        )

    return df, quarantine, metrics
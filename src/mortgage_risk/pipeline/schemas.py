"""Explicit positional schemas for the raw Freddie Mac text files.

The files have no header row, so a column is identified only by its position.
The order below follows the official file layout (July 2026 version).

Every column is read as a string on purpose. Bronze must keep the source values
unchanged (leading zeros, special codes such as "RA" or "999"). Types are
applied later in Silver, where a failed conversion can be detected and reported.
"""

from pyspark.sql.types import StringType, StructField, StructType

# Holds the original line when it does not have the expected number of fields.
CORRUPT_COLUMN = "_corrupt_record"

ORIGINATION_COLUMNS = [
    "credit_score",
    "first_payment_date",
    "first_time_homebuyer_flag",
    "maturity_date",
    "msa_code",
    "mortgage_insurance_pct",
    "number_of_units",
    "occupancy_status",
    "original_cltv",
    "original_dti",
    "original_upb",
    "original_ltv",
    "original_interest_rate",
    "channel",
    "prepayment_penalty_flag",
    "amortization_type",
    "property_state",
    "property_type",
    "postal_code",
    "loan_id",
    "loan_purpose",
    "original_loan_term",
    "number_of_borrowers",
    "seller_name",
    "super_conforming_flag",
    "pre_harp_loan_id",
    "special_eligibility_program",
    "harp_indicator",
    "property_valuation_method",
    "interest_only_flag",
    "vantage_score",
]

PERFORMANCE_COLUMNS = [
    "loan_id",
    "reporting_period",
    "current_actual_upb",
    "delinquency_status",
    "loan_age",
    "remaining_months_to_maturity",
    "defect_settlement_date",
    "modification_flag",
    "zero_balance_code",
    "zero_balance_effective_date",
    "current_interest_rate",
    "current_non_interest_bearing_upb",
    "last_paid_installment_due_date",
    "mi_recoveries",
    "net_sales_proceeds",
    "non_mi_recoveries",
    "total_expenses",
    "legal_costs",
    "maintenance_costs",
    "taxes_and_insurance",
    "miscellaneous_expenses",
    "actual_loss",
    "cumulative_modification_costs",
    "interest_rate_step_flag",
    "payment_deferral_flag",
    "estimated_ltv",
    "zero_balance_removal_upb",
    "delinquent_accrued_interest",
    "disaster_delinquency_flag",
    "borrower_assistance_plan",
    "current_period_modification_costs",
    "current_interest_bearing_upb",
    "mi_cancellation_flag",
    "servicer_name",
    "bankruptcy_cramdown_costs",
]


def build_raw_schema(columns: list[str]) -> StructType:
    """Build an all-string schema with one extra column for malformed lines.

    Args:
        columns: Column names in the same order as the fields in the file.

    Returns:
        A StructType to pass to the Spark CSV reader.
    """
    fields = [StructField(name, StringType(), nullable=True) for name in columns]
    fields.append(StructField(CORRUPT_COLUMN, StringType(), nullable=True))
    return StructType(fields)


# File-name prefix used by the provider -> columns of that file type.
RAW_FILE_TYPES = {
    "orig": ORIGINATION_COLUMNS,
    "perf": PERFORMANCE_COLUMNS,
}

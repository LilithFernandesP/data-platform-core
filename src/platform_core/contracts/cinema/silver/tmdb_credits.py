from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructType,
    TimestampType,
)

from platform_core.contracts.model import TableContract
from platform_core.contracts.utils.columns import _col

TMDB_CREDITS = TableContract(
    name="tmdb_credits",
    domain="cinema",
    layer="silver",
    version=1,
    owner="eng_team",
    description="TMDB movies credits data, including cast and crew information for each movie.",
    schema=StructType(
        [
            _col("tmdb_id", LongType(), False, "TMDB identifier (e.g. 120)."),
            _col(
                "credit_id",
                StringType(),
                False,
                "TMDB credit identifier (e.g. 52fe420dc3a36847f800b579).",
            ),
            _col("person_id", LongType(), False, "TMDB person identifier (e.g. 287)."),
            _col(
                "person_name", StringType(), False, "TMDB person name (e.g. Brad Pitt)."
            ),
            _col(
                "person_popularity", DoubleType(), True, "TMDB person popularity score."
            ),
            _col(
                "role",
                StringType(),
                False,
                "Role of the person in the movie (e.g. ACTOR , DIRECTOR).",
            ),
            _col(
                "credit_order",
                IntegerType(),
                True,
                "Order of the credit in the movie (e.g. 0 for lead actor), Null for directors.",
            ),
            _col(
                "character_name",
                StringType(),
                True,
                "Character name played by the person in the movie (e.g. Tyler Durden), Null for directors.",
            ),
            _col(
                "ingested_at",
                TimestampType(),
                False,
                "Timestamp when the record was ingested into the system.",
            ),
        ]
    ),
)

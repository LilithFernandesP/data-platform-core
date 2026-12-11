from pyspark.sql.types import StructField


def _col(name, dtype, nullable, comment, **extra):
    return StructField(
        name=name,
        dataType=dtype,
        nullable=nullable,
        metadata={"comment": comment, **extra},
    )

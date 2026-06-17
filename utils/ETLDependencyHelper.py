"""Helper for checking and updating ETL unit-of-work (UOW) dependencies.

This module is a library: it does NOT configure root logging. The entry-point
script is responsible for `logging.basicConfig(...)`. Every method either
returns a usable result or raises, so failures propagate to the caller (and,
ultimately, fail the Airflow task).
"""

import logging
from typing import Optional, Tuple
import pandas as pd
from sqlalchemy import URL, create_engine, text
from sqlalchemy.exc import SQLAlchemyError

logger = logging.getLogger(__name__)


class ETLDependencyHelper:
    def __init__(
        self,
        host: str,
        user: str,
        password: str,
        port: int,
        db: str,
    ):
        self.host = host
        self.user = user
        self.port = port
        self.db = db

        # URL.create handles escaping of every component (not just the
        # password), so special characters in any field are safe.
        url = URL.create(
            "mysql+pymysql",
            username=user,
            password=password,
            host=host,
            port=port,
            database=db,
        )

        try:
            self.engine = create_engine(url)
            self.conn = self.engine.connect()
            logger.info("Database connection established")
        except Exception:
            logger.exception("Failed to connect to MySQL")
            raise

    def close(self) -> None:
        """Close the connection and dispose the engine.

        Defensive: safe to call even if __init__ failed partway, and never
        raises (cleanup failures are logged, not propagated).
        """
        try:
            conn = getattr(self, "conn", None)
            if conn is not None:
                conn.close()

            engine = getattr(self, "engine", None)
            if engine is not None:
                engine.dispose()

            logger.info("Database connection closed")
        except Exception:
            logger.exception("Failed to close database connection")

    def get_uow_value(self, tgt_uow_id: str):
        """Return the configured uow_value for a UOW ID, or raise if absent."""
        try:
            query = text("""
                SELECT uow_value
                FROM data_center.etl_uow_config
                WHERE uow_id = :tgt_uow_id
            """)

            df = pd.read_sql_query(query, self.conn, params={"tgt_uow_id": tgt_uow_id})

            if df.empty:
                raise ValueError(f"No uow_value found for {tgt_uow_id}")

            return df["uow_value"].iat[0]

        except Exception:
            logger.exception("Failed getting uow_value for %s", tgt_uow_id)
            raise

    def check_max_retry(self, tgt_uow_id: str) -> int:
        """Return the configured max retry count as a native int.

        MAX(...) always returns one row, so a missing config shows up as a
        NULL value (NaN) rather than an empty frame; both cases raise.
        Returning a plain int (not a numpy int64) matters for callers that
        validate the type with isinstance(..., int).
        """
        try:
            query = text("""
                SELECT MAX(max_retry) AS retry_times
                FROM data_center.etl_table_dependency_config
                WHERE tgt_uow_id = :tgt_uow_id
            """)

            df = pd.read_sql_query(query, self.conn, params={"tgt_uow_id": tgt_uow_id})

            retry_value = df["retry_times"].iat[0] if not df.empty else None
            if retry_value is None or pd.isna(retry_value):
                raise ValueError(
                    f"No max_retry configured in dependency config for {tgt_uow_id}"
                )

            return int(retry_value)

        except Exception:
            logger.exception("Failed checking max retry for %s", tgt_uow_id)
            raise

    def check_src_ready(
        self,
        tgt_uow_id: str,
        src_offset_steps_in_mins: Optional[int] = None,
    ) -> Tuple[int, pd.DataFrame]:
        """Check whether every enabled source dependency is ready.

        Returns (ready_flag, df). ready_flag is 1 only when all dependency
        rows report ready; otherwise 0.
        """
        query = text("""
            SELECT
                dep.tgt_uow_id,
                tgt_cfg.uow_value AS tgt_uow_value,
                dep.src_uow_id,
                src_cfg.uow_value AS src_uow_value,
                TIMESTAMPADD(
                    MINUTE,
                    dep.src_offset_steps_in_mins,
                    tgt_cfg.uow_value
                ) AS expect_src_uow_value,
                CASE
                    WHEN dep.enable_flag = 1
                     AND TIMESTAMPDIFF(
                            MINUTE,
                            tgt_cfg.uow_value,
                            src_cfg.uow_value
                         ) >= COALESCE(
                                :src_offset_steps_in_mins,
                                dep.src_offset_steps_in_mins
                            )
                    THEN 1
                    ELSE 0
                END AS ready_flag,
                1 AS retry_times,
                CURRENT_TIMESTAMP AS cre_ts,
                NULL AS upd_ts
            FROM data_center.etl_table_dependency_config dep
            INNER JOIN data_center.etl_uow_config tgt_cfg
                ON dep.tgt_uow_id = tgt_cfg.uow_id
            LEFT JOIN data_center.etl_uow_config src_cfg
                ON dep.src_uow_id = src_cfg.uow_id
            WHERE dep.tgt_uow_id = :tgt_uow_id
              AND dep.enable_flag = 1
        """)

        try:
            df = pd.read_sql_query(
                query,
                self.conn,
                params={
                    "tgt_uow_id": tgt_uow_id,
                    "src_offset_steps_in_mins": src_offset_steps_in_mins,
                },
            )

            if df.empty:
                # No enabled dependency rows. This may be intentional (nothing
                # to wait on) or a misconfigured tgt_uow_id; log so it's visible.
                logger.warning(
                    "No enabled dependencies found for %s; treating as ready",
                    tgt_uow_id,
                )
                return 1, df

            ready_flag = int((df["ready_flag"] == 1).all())
            return ready_flag, df

        except Exception:
            logger.exception("Failed checking dependency for %s", tgt_uow_id)
            raise

    def update_check_log(self, df: pd.DataFrame) -> None:
        """Append dependency-check results to the log table."""
        try:
            if df.empty:
                logger.warning("No records to insert into check log")
                return

            df.to_sql(
                name="etl_table_dependency_check_log",
                schema=self.db,
                con=self.conn,
                if_exists="append",
                index=False,
                method="multi",
                chunksize=1000,
            )
            self.conn.commit()

            logger.info("%d rows inserted into log table", len(df))

        except Exception:
            logger.exception("Failed inserting dependency check log")
            raise

    def continue_check(
        self,
        tgt_uow_id: str,
        max_retry_reached_flag: bool,
    ) -> Tuple[int, int]:
        """Return (ready_flag, continue_flag) for one polling iteration."""
        try:
            if max_retry_reached_flag:
                logger.warning("Max retry reached for %s", tgt_uow_id)
                return 0, 0

            ready_flag, df = self.check_src_ready(tgt_uow_id)
            if ready_flag:
                return 1, 0

            self.update_check_log(df)
            return 0, 1

        except Exception:
            logger.exception("Failed continue_check for %s", tgt_uow_id)
            raise

    def update_uow_value(
        self,
        uow_id: str,
        uow_value=None,
        src_offset_steps_in_mins: Optional[int] = None,
    ) -> None:
        """Advance the uow_value for a UOW ID in its own transaction."""
        try:
            with self.engine.begin() as conn:
                result = conn.execute(
                    text("""
                        UPDATE data_center.etl_uow_config
                        SET
                            uow_value =
                                TIMESTAMPADD(
                                    MINUTE,
                                    COALESCE(:src_offset_steps_in_mins, incremental_steps_in_mins),
                                    COALESCE(:uow_value, uow_value)
                                ),
                            upd_ts = CURRENT_TIMESTAMP
                        WHERE uow_id = :uow_id
                    """),
                    {
                        "uow_id": uow_id,
                        "uow_value": uow_value,
                        "src_offset_steps_in_mins": src_offset_steps_in_mins,
                    },
                )

            # MySQL reports *changed* rows, so 0 can mean "not found" OR
            # "value unchanged". Warn rather than raise to avoid false failures;
            # a genuinely missing uow_id is caught later by get_uow_value.
            if result.rowcount == 0:
                logger.warning(
                    "Update for uow_id=%s affected 0 rows (not found or unchanged)",
                    uow_id,
                )

            logger.info(
                "Updated uow_id=%s, uow_value=%s, src_offset_steps_in_mins=%s",
                uow_id,
                uow_value,
                src_offset_steps_in_mins,
            )

        except SQLAlchemyError:
            logger.exception("Failed updating uow_id=%s", uow_id)
            raise
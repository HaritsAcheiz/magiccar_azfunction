import pandas as pd
from dotenv import load_dotenv
import os
from deltalake import DeltaTable, write_deltalake
import logging
import time
import psutil
import fsspec


# Set up logging
logger = logging.getLogger(__name__)

load_dotenv(override=True)
ACCOUNT_NAME = os.getenv('ACCOUNT_NAME')
CONTAINER_NAME = os.getenv('CONTAINER_NAME')
ACCOUNT_KEY = os.getenv('ACCOUNT_KEY')

# Fallback and validation for CONTAINER_NAME
# In Azure, sometimes system variables inject invalid IDs. We default to 'data' per documentation.
if not CONTAINER_NAME or '--' in CONTAINER_NAME or len(CONTAINER_NAME) > 20:
    logger.warning(f"Detected invalid or missing CONTAINER_NAME: '{CONTAINER_NAME}'. Defaulting to 'data'.")
    CONTAINER_NAME = 'data'

logger.info(f"Initialized Azure storage configuration - Account: {ACCOUNT_NAME}, Container: {CONTAINER_NAME}")
logger.info(f"Initial memory usage: {psutil.virtual_memory().percent}%")


class azure_storage_utility:
    """
    Utility class for Azure storage operations.
    This class can be extended with more methods as needed.
    """
    def __init__(self):
        self.account_name = ACCOUNT_NAME
        self.container_name = CONTAINER_NAME
        self.account_key = ACCOUNT_KEY
        logger.info(f"Azure storage utility initialized - Account: {self.account_name}, Container: {self.container_name}")

    def upsert_delta_table(df, target_path, key_col=None, batch_size=500, convert_to_str=True, mode="merge", schema_evolution_mode="mergeSchema"):
        """
        Upsert new data into an existing Delta table, or create new Delta table if it doesn't exist.
        
        :param df: DataFrame containing new data to upsert
        :param target_path: Path to the existing Delta table
        :param key_col: Single column name (string) or list of column names for join condition (required for merge mode)
        :param batch_size: Number of rows to process in each batch (default: 500)
        :param convert_to_str: Whether to convert all columns to string type (default: True)
        :param mode: Write mode - "merge", "overwrite", or "append" (default: "merge")
        :param schema_evolution_mode: Schema evolution mode - "mergeSchema", "overwriteSchema", or "strict" (default: "mergeSchema")
        """
        start_time = time.time()
        logger.info(f"Starting upsert operation - Target: {target_path}, Rows: {len(df)}, Key columns: {key_col}, Batch size: {batch_size}, Convert to str: {convert_to_str}, Mode: {mode}, Schema evolution: {schema_evolution_mode}")
        logger.info(f"Memory usage at start: {psutil.virtual_memory().percent}%")
        
        # Validate mode parameter
        valid_modes = ["merge", "overwrite", "append"]
        if mode not in valid_modes:
            error_msg = f"Invalid mode '{mode}'. Must be one of: {valid_modes}"
            logger.error(error_msg)
            raise ValueError(error_msg)
        
        # Validate key_col for merge mode
        if mode == "merge" and key_col is None:
            error_msg = "key_col parameter is required for merge mode"
            logger.error(error_msg)
            raise ValueError(error_msg)
        
        storage_options = {
        "ACCOUNT_NAME": ACCOUNT_NAME,
        "ACCESS_KEY": ACCOUNT_KEY,
        }
        
        logger.debug(f"Using storage options with account: {ACCOUNT_NAME}")
        
        try:
            if convert_to_str:
                logger.info("Converting DataFrame columns to string type")
                logger.info(f"Memory usage before conversion: {psutil.virtual_memory().percent}%")
                original_dtypes = df.dtypes.to_dict()
                logger.debug(f"Original data types: {original_dtypes}")
                df = df.astype(str)
                logger.debug("Successfully converted all columns to string type")
                logger.info(f"Memory usage after conversion: {psutil.virtual_memory().percent}%")
            else:
                logger.info("Keeping original DataFrame data types")
                logger.debug(f"DataFrame data types: {df.dtypes.to_dict()}")
        except Exception as e:
            logger.error(f"Error during data type conversion: {str(e)}")
            raise
        
        # Handle overwrite and append modes
        if mode in ["overwrite", "append"]:
            logger.info(f"Performing {mode} operation")
            
            try:
                write_start = time.time()
                logger.info(f"Memory usage before write: {psutil.virtual_memory().percent}%")
                
                # Prepare schema evolution options based on schema_evolution_mode
                if schema_evolution_mode == "mergeSchema":
                    schema_mode = "merge"
                elif schema_evolution_mode == "overwriteSchema":
                    schema_mode = "overwrite"
                else:
                    schema_mode = None  # Default behavior (strict)
                
                write_deltalake(
                    table_or_uri=target_path,
                    data=df,
                    storage_options=storage_options,
                    mode=mode,
                    schema_mode=schema_mode
                )
                write_duration = time.time() - write_start
                total_duration = time.time() - start_time
                logger.info(f"Memory usage after write: {psutil.virtual_memory().percent}%")
                logger.info(f"Successfully wrote {len(df)} rows to {target_path} using {mode} mode in {write_duration:.2f}s (total operation: {total_duration:.2f}s)")
                return
            except Exception as e:
                logger.error(f"Failed to write Delta table in {mode} mode: {str(e)}")
                if "schema" in str(e).lower():
                    logger.error("Schema mismatch detected. Consider using schema_evolution_mode='mergeSchema' to allow schema evolution.")
                raise
        
        # Handle merge mode
        logger.info("Performing merge operation")
        
        # Check if Delta table exists
        logger.info(f"Checking if Delta table exists at: {target_path}")
        try:
            dt = DeltaTable(target_path, storage_options=storage_options)
            table_exists = True
            existing_schema = dt.schema()
            logger.info(f"Delta table exists with schema: {existing_schema}")
        except Exception as e:
            table_exists = False
            logger.info(f"Delta table does not exist (will create new): {str(e)}")

        if not table_exists:
            # Create new Delta table if it doesn't exist
            logger.info("Creating new Delta table")
            try:
                create_start = time.time()
                logger.info(f"Memory usage before table creation: {psutil.virtual_memory().percent}%")
                write_deltalake(
                    table_or_uri=target_path,
                    data=df,
                    storage_options=storage_options,
                    mode="overwrite"
                )
                create_duration = time.time() - create_start
                total_duration = time.time() - start_time
                logger.info(f"Memory usage after table creation: {psutil.virtual_memory().percent}%")
                logger.info(f"Created new Delta table with {len(df)} rows at {target_path} in {create_duration:.2f}s (total: {total_duration:.2f}s)")
                return
            except Exception as e:
                logger.error(f"Failed to create new Delta table: {str(e)}")
                raise

        # Ensure key_col is a list for consistent processing
        if isinstance(key_col, str):
            key_columns = [key_col]
            logger.debug(f"Converted single key column '{key_col}' to list")
        else:
            key_columns = key_col
            logger.debug(f"Using multiple key columns: {key_columns}")
        
        # Validate key columns exist in DataFrame
        missing_cols = [col for col in key_columns if col not in df.columns]
        if missing_cols:
            error_msg = f"Key columns {missing_cols} not found in DataFrame. Available columns: {list(df.columns)}"
            logger.error(error_msg)
            raise ValueError(error_msg)
        
        logger.info(f"Validated key columns {key_columns} exist in DataFrame")
        
        # Build predicate condition for multiple key columns
        def build_predicate(key_columns):
            conditions = []
            for col in key_columns:
                escaped_col = f"`{col}`"
                conditions.append(f"target.{escaped_col} = source.{escaped_col}")
            predicate_str = " AND ".join(conditions)
            logger.debug(f"Built predicate: {predicate_str}")
            return predicate_str
        
        # Build the merge predicate
        predicate = build_predicate(key_columns)
        logger.info(f"Using merge predicate: {predicate}")
        
        # Process data in batches
        total_rows = len(df)
        num_batches = (total_rows + batch_size - 1) // batch_size
        
        logger.info(f"Processing {total_rows} rows in {num_batches} batches of size {batch_size}")
        logger.info(f"Memory usage before batch processing: {psutil.virtual_memory().percent}%")
        
        successful_batches = 0
        failed_batches = 0
        
        for i in range(0, total_rows, batch_size):
            batch_start_time = time.time()
            batch_end = min(i + batch_size, total_rows)
            batch_df = df.iloc[i:batch_end]
            batch_num = (i // batch_size) + 1
            
            logger.info(f"Processing batch {batch_num}/{num_batches} (rows {i+1}-{batch_end}, {len(batch_df)} records)")
            logger.info(f"Memory usage at batch {batch_num} start: {psutil.virtual_memory().percent}%")
            
            try:
                # Re-read the Delta table for each batch to get the latest state
                logger.debug(f"Re-reading Delta table for batch {batch_num}")
                dt = DeltaTable(target_path, storage_options=storage_options)
                
                # Log unique values in key columns for this batch
                for col in key_columns:
                    unique_vals = batch_df[col].nunique()
                    logger.debug(f"Batch {batch_num}: {unique_vals} unique values in key column '{col}'")
                
                # Perform merge operation for current batch
                logger.debug(f"Executing merge operation for batch {batch_num}")
                merge_start = time.time()
                
                (
                    dt.merge(
                        source=batch_df,
                        predicate=predicate,
                        source_alias="source",
                        target_alias="target",
                        merge_schema=False  # Changed to False to prevent schema conflicts
                    )
                    .when_matched_update_all() 
                    .when_not_matched_insert_all()
                    .execute()
                )
                
                merge_duration = time.time() - merge_start
                batch_duration = time.time() - batch_start_time
                successful_batches += 1
                
                logger.info(f"Memory usage after batch {batch_num}: {psutil.virtual_memory().percent}%")
                logger.info(f"Batch {batch_num} completed successfully in {batch_duration:.2f}s (merge: {merge_duration:.2f}s)")
                
            except Exception as e:
                failed_batches += 1
                batch_duration = time.time() - batch_start_time
                logger.error(f"Batch {batch_num} failed after {batch_duration:.2f}s: {str(e)}")
                logger.error(f"Batch {batch_num} DataFrame info: shape={batch_df.shape}, columns={list(batch_df.columns)}")
                raise
        
        total_duration = time.time() - start_time
        logger.info(f"Memory usage at operation end: {psutil.virtual_memory().percent}%")
        logger.info(f"Upsert operation completed - Total duration: {total_duration:.2f}s, Successful batches: {successful_batches}, Failed batches: {failed_batches}")

    def read_delta_table(table_path, columns=None):
        """
        Read a Delta table and return it as a Pandas DataFrame.
        If the table does not exist, return None.
        
        :param table_path: Path to the Delta table
        :param columns: Optional list of column names to load
        :return: DataFrame containing the data from the Delta table, or None if not found
        """
        start_time = time.time()
        logger.info(f"Starting read operation for Delta table: {table_path} (Columns: {columns})")
        logger.info(f"Memory usage at read start: {psutil.virtual_memory().percent}%")
        
        storage_options = {
            "ACCOUNT_NAME": ACCOUNT_NAME,
            "ACCESS_KEY": ACCOUNT_KEY,
        }
        
        logger.debug(f"Using storage options with account: {ACCOUNT_NAME}")
        
        try:
            logger.debug("Initializing DeltaTable connection")
            dt = DeltaTable(table_uri=table_path, storage_options=storage_options)
            
            logger.debug("Converting Delta table to Pandas DataFrame")
            logger.info(f"Memory usage before DataFrame conversion: {psutil.virtual_memory().percent}%")
            read_start = time.time()
            df = dt.to_pandas(columns=columns)
            read_duration = time.time() - read_start
            total_duration = time.time() - start_time
            
            logger.info(f"Memory usage after DataFrame conversion: {psutil.virtual_memory().percent}%")
            logger.info(f"Successfully read Delta table in {read_duration:.2f}s (total: {total_duration:.2f}s)")
            logger.debug(f"DataFrame columns: {list(df.columns)}")
            logger.debug(f"DataFrame data types: {df.dtypes.to_dict()}")
            
            return df
            
        except Exception as e:
            duration = time.time() - start_time
            logger.warning(f"Failed to read Delta table after {duration:.2f}s: {str(e)}")
            logger.debug(f"Exception details: {type(e).__name__}: {str(e)}")
            return None

    def write_parquet_to_blob(df, target_path):
        """
        Write a DataFrame to a Parquet file in Azure blob storage using fsspec.
        
        :param df: DataFrame to write to Parquet format
        :param target_path: Path to the target Parquet file in blob storage
        """
        start_time = time.time()
        logger.info(f"Starting Parquet write operation - Target: {target_path}, Rows: {len(df)}, Columns: {len(df.columns)}")
        logger.info(f"Memory usage at start: {psutil.virtual_memory().percent}%")
        
        logger.debug(f"Using storage account: {ACCOUNT_NAME}")
        logger.debug(f"DataFrame shape: {df.shape}")
        logger.debug(f"DataFrame columns: {list(df.columns)}")
        logger.debug(f"DataFrame data types: {df.dtypes.to_dict()}")
        
        try:
            # Set up the filesystem
            logger.debug("Initializing fsspec filesystem for Azure Blob Storage")
            fs = fsspec.filesystem(
                'abfs',
                account_name=ACCOUNT_NAME,
                account_key=ACCOUNT_KEY
            )
            
            logger.info(f"Memory usage before Parquet write: {psutil.virtual_memory().percent}%")
            write_start = time.time()
            
            # Write DataFrame to Parquet format in blob storage
            logger.debug(f"Opening blob storage file for writing: {target_path}")
            with fs.open(target_path, 'wb') as f:
                df.to_parquet(f,compression='snappy', index=False)
            
            write_duration = time.time() - write_start
            total_duration = time.time() - start_time
            
            logger.info(f"Memory usage after Parquet write: {psutil.virtual_memory().percent}%")
            logger.info(f"Successfully wrote {len(df)} rows to Parquet file {target_path} in {write_duration:.2f}s (total: {total_duration:.2f}s)")
            
        except Exception as e:
            duration = time.time() - start_time
            logger.error(f"Failed to write Parquet file after {duration:.2f}s: {str(e)}")
            logger.error(f"DataFrame info: shape={df.shape}, columns={list(df.columns)}")
            logger.debug(f"Exception details: {type(e).__name__}: {str(e)}")
            raise

    def delta_table_cleanup(path):
        """
        Clean up Delta table files in the specified path.
        """
        logger.info(f"Starting Delta table cleanup for path: {path}")
        storage_options = {
            "ACCOUNT_NAME": ACCOUNT_NAME,
            "ACCESS_KEY": ACCOUNT_KEY,
        }
        try:
            # Initialize DeltaTable connection
            dt = DeltaTable(table_uri=path, storage_options=storage_options)
            dt.optimize.compact()
            del dt
            logger.info(f"Successfully cleaned up Delta table at path: {path}")
        except Exception as e:
            logger.error(f"Failed to clean up Delta table at path {path}: {str(e)}")
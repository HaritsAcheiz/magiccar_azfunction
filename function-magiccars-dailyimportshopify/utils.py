from dotenv import load_dotenv
from deltalake import DeltaTable, write_deltalake
from azure.storage.blob import BlobServiceClient
import logging
import time
import psutil
import fsspec
import io
import os
import pandas as pd
import asyncio
import aiohttp
from concurrent.futures import ThreadPoolExecutor
import sys

# Set up logging
logger = logging.getLogger(__name__)

# Suppress Azure SDK verbose logging
logging.getLogger('azure.core.pipeline.policies.http_logging_policy').setLevel(logging.WARNING)
logging.getLogger('azure.storage').setLevel(logging.WARNING)

load_dotenv()
ACCOUNT_NAME = os.getenv('ACCOUNT_NAME')
CONTAINER_NAME = os.getenv('CONTAINER_NAME')
ACCOUNT_KEY = os.getenv('ACCOUNT_KEY')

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

    def blob_to_csv(path):
        """
        Read CSV file(s) from Azure Blob Storage and return as pandas DataFrame
        
        Args:
            path (str): Blob path - if it's a directory, reads all CSV files in that directory
                    if it's a file path, reads only that specific CSV file
                    Examples: 
                    - "a/b/c" (directory) - reads all CSV files in directory c
                    - "a/b/c/d.csv" (file) - reads only d.csv
        
        Returns:
            pd.DataFrame: DataFrame containing the CSV data
        """
        try:
            # Load environment variables
            load_dotenv()
            
            # Get credentials from environment variables
            account_name = os.getenv("ACCOUNT_NAME")
            account_key = os.getenv("ACCOUNT_KEY")
            container_name = os.getenv("CONTAINER_NAME")
            
            if not all([account_name, account_key, container_name]):
                print("Error: Missing required environment variables")
                return pd.DataFrame()
            
            # Create BlobServiceClient
            blob_service_client = BlobServiceClient(
                account_url=f"https://{account_name}.blob.core.windows.net",
                credential=account_key
            )
            
            # Get container client
            container_client = blob_service_client.get_container_client(container_name)
            
            # Check if path is a specific file (ends with .csv) or a directory
            if path.endswith('.csv'):
                # Single file case
                print(f"Reading CSV file: {path}")
                blob_client = blob_service_client.get_blob_client(
                    container=container_name, 
                    blob=path
                )
                
                # Download blob content
                blob_data = blob_client.download_blob()
                csv_content = blob_data.readall().decode('utf-8')
                
                # Read CSV into DataFrame with low_memory=False to avoid dtype warnings
                df = pd.read_csv(io.StringIO(csv_content), low_memory=False)
                print(f"✓ Successfully read {path} ({len(df):,} rows)")
                return df
            
            else:
                # Directory case - read all CSV files in the directory asynchronously
                # Ensure directory path ends with '/' for proper prefix matching
                if path and not path.endswith('/'):
                    path += '/'
                
                # List all CSV blobs in the directory
                print(f"Scanning directory: {path}")
                csv_blobs = []
                blob_list = container_client.list_blobs(name_starts_with=path)
                
                for blob in blob_list:
                    if blob.name.endswith('.csv'):
                        csv_blobs.append(blob.name)
                
                if not csv_blobs:
                    print(f"No CSV files found in directory '{path}'")
                    return pd.DataFrame()
                
                print(f"Found {len(csv_blobs)} CSV files to read")
                
                # Track progress
                import threading
                progress_lock = threading.Lock()
                completed_count = 0
                
                # Function to read a single blob
                def read_single_blob(blob_info):
                    nonlocal completed_count
                    blob_name, index = blob_info
                    try:
                        blob_client = blob_service_client.get_blob_client(
                            container=container_name, 
                            blob=blob_name
                        )
                        
                        blob_data = blob_client.download_blob()
                        csv_content = blob_data.readall().decode('utf-8')
                        
                        # Read CSV with low_memory=False to avoid dtype warnings
                        df = pd.read_csv(io.StringIO(csv_content), low_memory=False)
                        # Add a column to track source file
                        df['_source_file'] = blob_name
                        
                        # Update progress with thread safety
                        with progress_lock:
                            completed_count += 1
                            percent = (completed_count / len(csv_blobs)) * 100
                            file_name = os.path.basename(blob_name)
                            sys.stdout.write(f'\rProgress: [{completed_count}/{len(csv_blobs)}] {percent:.1f}% - Last: {file_name[:50]}{"..." if len(file_name) > 50 else ""}     ')
                            sys.stdout.flush()
                        
                        return df
                        
                    except Exception as e:
                        with progress_lock:
                            completed_count += 1
                        print(f"\n✗ Failed to read {blob_name}: {str(e)}")
                        return None
                
                # Read all CSV files concurrently using ThreadPoolExecutor
                dataframes = []
                blob_info_list = [(blob, i) for i, blob in enumerate(csv_blobs)]
                
                # Use ThreadPoolExecutor for concurrent reads
                with ThreadPoolExecutor(max_workers=10) as executor:
                    results = list(executor.map(read_single_blob, blob_info_list))
                
                # Filter out None results and collect valid dataframes
                dataframes = [df for df in results if df is not None]
                
                print()  # New line after progress
                
                if not dataframes:
                    print(f"Failed to read any CSV files from directory '{path}'")
                    return pd.DataFrame()
                
                # Combine all DataFrames
                print(f"Combining {len(dataframes)} CSV files...")
                combined_df = pd.concat(dataframes, ignore_index=True)
                print(f"✓ Successfully combined {len(dataframes)} files ({len(combined_df):,} total rows)")
                return combined_df
            
        except Exception as e:
            print(f"Error reading from blob: {str(e)}")
            return pd.DataFrame()
    
    def csv_to_blob(dataframe, blob_name):
        """
        Upload a pandas DataFrame as CSV to Azure Blob Storage
        
        Args:
            dataframe (pd.DataFrame): Pandas DataFrame to upload
            blob_name (str): Name of the blob (including path, e.g., "data/file.csv")
        
        Returns:
            tuple: (success: bool, blob_url: str, error_message: str)
        """
        try:
            # Load environment variables
            load_dotenv()
            
            # Get credentials from environment variables
            account_name = ACCOUNT_NAME
            account_key = ACCOUNT_KEY
            container_name = CONTAINER_NAME
            
            if not all([account_name, account_key, container_name]):
                return False, "", "Missing required environment variables: AZURE_STORAGE_ACCOUNT_NAME, AZURE_STORAGE_ACCOUNT_KEY, AZURE_STORAGE_CONTAINER_NAME"
            
            # Create BlobServiceClient
            blob_service_client = BlobServiceClient(
                account_url=f"https://{account_name}.blob.core.windows.net",
                credential=account_key
            )
            
            # Get blob client
            blob_client = blob_service_client.get_blob_client(
                container=container_name, 
                blob=blob_name
            )
            
            # Convert DataFrame to CSV in memory
            csv_buffer = io.StringIO()
            dataframe.to_csv(csv_buffer, index=False)
            csv_data = csv_buffer.getvalue()
            
            # Upload CSV data to blob
            blob_client.upload_blob(csv_data, overwrite=True, content_type='text/csv')
            
            blob_url = f"https://{account_name}.blob.core.windows.net/{container_name}/{blob_name}"
            return True, blob_url, f"Successfully uploaded DataFrame to {blob_name}"
            
        except Exception as e:
            return False, "", f"Error uploading DataFrame: {str(e)}"
    def upload_directory_to_blob(local_dir, blob_prefix):
        """
        Upload all files from a local directory to Azure Blob Storage under a new blob prefix (directory).
        
        Args:
            local_dir (str): Path to the local directory containing files to upload.
            blob_prefix (str): Blob prefix (simulated directory) in the container, e.g., "newdir/".
        """
        # Load environment variables
        account_name = os.getenv("ACCOUNT_NAME")
        account_key = os.getenv("ACCOUNT_KEY")
        container_name = os.getenv("CONTAINER_NAME")
        
        if not all([account_name, account_key, container_name]):
            print("Missing required environment variables.")
            return
        
        blob_service_client = BlobServiceClient(
            account_url=f"https://{account_name}.blob.core.windows.net",
            credential=account_key
        )
        container_client = blob_service_client.get_container_client(container_name)
        
        for root, dirs, files in os.walk(local_dir):
            for file in files:
                local_path = os.path.join(root, file)
                # Construct blob path with prefix
                relative_path = os.path.relpath(local_path, local_dir)
                blob_path = os.path.join(blob_prefix, relative_path).replace("\\", "/")
                
                print(f"Uploading {local_path} to {blob_path} ...")
                with open(local_path, "rb") as data:
                    container_client.upload_blob(blob_path, data, overwrite=True)
        print("✓ All files uploaded.")
    def list_blobs_in_directory(directory_path):
        """
        List all blobs (files) in a given Azure Blob Storage directory.

        Args:
            directory_path (str): The path within the container to list blobs from (e.g., 'Files/Final Import Shopify/')

        Returns:
            list: List of blob names (str) found in the directory.
        """
        load_dotenv()
        account_name = os.getenv("ACCOUNT_NAME")
        account_key = os.getenv("ACCOUNT_KEY")
        container_name = os.getenv("CONTAINER_NAME")

        if not all([account_name, account_key, container_name]):
            logger.error("Missing required Azure environment variables.")
            return []

        blob_service_client = BlobServiceClient(
            account_url=f"https://{account_name}.blob.core.windows.net",
            credential=account_key
        )
        container_client = blob_service_client.get_container_client(container_name)

        # Ensure directory path ends with '/' for proper prefix matching
        if directory_path and not directory_path.endswith('/'):
            directory_path += '/'

        blob_list = container_client.list_blobs(name_starts_with=directory_path)
        return [blob.name for blob in blob_list]
    
    def download_blobs_in_directory(blob_prefix, local_dir):
        """
        Download all blobs (files) from a given Azure Blob Storage directory to a local directory.

        Args:
            blob_prefix (str): The path within the container to list and download blobs from (e.g., 'Files/Final Import Shopify/')
            local_dir (str): Local directory to save downloaded files.
        """
        load_dotenv()
        account_name = os.getenv("ACCOUNT_NAME")
        account_key = os.getenv("ACCOUNT_KEY")
        container_name = os.getenv("CONTAINER_NAME")

        if not all([account_name, account_key, container_name]):
            print("Missing required Azure environment variables.")
            return

        blob_service_client = BlobServiceClient(
            account_url=f"https://{account_name}.blob.core.windows.net",
            credential=account_key
        )
        container_client = blob_service_client.get_container_client(container_name)

        if blob_prefix and not blob_prefix.endswith('/'):
            blob_prefix += '/'

        blobs = container_client.list_blobs(name_starts_with=blob_prefix)
        os.makedirs(local_dir, exist_ok=True)

        for blob in blobs:
            blob_name = blob.name
            local_path = os.path.join(local_dir, os.path.basename(blob_name))
            print(f"Downloading {blob_name} to {local_path} ...")
            blob_client = blob_service_client.get_blob_client(container=container_name, blob=blob_name)
            with open(local_path, "wb") as file:
                file.write(blob_client.download_blob().readall())
        print("✓ All files downloaded.")
    
    def download_file_blob(blob_path, target_path):
        """
        Download a single file from Azure Blob Storage to a local path.
        
        :param blob_path: Path to the blob in Azure Blob Storage (e.g., 'folder/file.txt')
        :param target_path: Local file path to save the downloaded file (e.g., '/local/folder/file.txt')
        """
        logger.info(f"Starting download of blob '{blob_path}' to local path '{target_path}'")
        account_name = os.getenv("ACCOUNT_NAME")
        account_key = os.getenv("ACCOUNT_KEY")
        container_name = os.getenv("CONTAINER_NAME")
        try:
            # Create BlobServiceClient using instance credentials
            blob_service_client = BlobServiceClient(
                account_url=f"https://{account_name}.blob.core.windows.net",
                credential=account_key
            )
            
            # Get blob client
            blob_client = blob_service_client.get_blob_client(
                container=container_name,
                blob=blob_path
            )
            
            # Ensure the local directory exists
            os.makedirs(os.path.dirname(target_path), exist_ok=True)
            
            # Download and save the blob to the local file
            with open(target_path, "wb") as local_file:
                download_stream = blob_client.download_blob()
                local_file.write(download_stream.readall())
            
            logger.info(f"Successfully downloaded blob '{blob_path}' to '{target_path}'")
            
        except Exception as e:
            logger.error(f"Failed to download blob '{blob_path}': {str(e)}")
            raise
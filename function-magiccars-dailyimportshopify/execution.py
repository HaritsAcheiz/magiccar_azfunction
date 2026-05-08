from shopify import ShopifyApp
from dotenv import load_dotenv
import os
import time
import logging
import pandas as pd
import re
import tempfile
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from utils import azure_storage_utility as azs


def setup_module_logger():
    logger = logging.getLogger('shopify')
    logger.propagate = True  # Ensure logs propagate to root logger
    return logger

logger = setup_module_logger()

def get_temp_dir():
    # Use TMP if set, otherwise fall back to system tmp
    return os.getenv("TMP", tempfile.gettempdir())

# Get logger for this module

def sample_task():
    logger = logging.getLogger('shopify')
    logger.info('Starting sample task')
    logger.info('This is sample task, if succeeded executing this then function can be executed also!')
    logger.info('Sample task steps:')
    logger.info('1. Initializing...')
    logger.info('2. Processing...')
    logger.info('3. Completing...')
    logger.info('Sample task completed successfully!')

    
def update_files_task():
    logger = logging.getLogger('shopify')
    # Usage
    load_dotenv()
    ACCOUNT_NAME = os.getenv('ACCOUNT_NAME')
    CONTAINER_NAME = os.getenv('CONTAINER_NAME')
    ACCOUNT_KEY = os.getenv('ACCOUNT_KEY')
    store_name=os.getenv('STORE_NAME')
    access_token=os.getenv('ACCESS_TOKEN')
    api_version=os.getenv('SHOPIFY_API_VERSION')
    # ============================== Create Session ====================================
    s = ShopifyApp(
        store_name=os.getenv('STORE_NAME'),
        access_token=os.getenv('ACCESS_TOKEN'),
        api_version=os.getenv('SHOPIFY_API_VERSION'),
        log_file_path=os.getenv('LOG_FILE_PATH')  # Optional: Set via env var, e.g., /path/to/logs/shopify.log
    )
    logger.info(f"Store Name: {store_name}")
    logger.info(f"Access Token: {access_token}")
    logger.info(f"API Version: {api_version}")
    logger.info(f"{s}")


    logger.info(f"Store Name: {store_name}")
    logger.info(f"Access Token: {access_token}")
    logger.info(f"API Version: {api_version}")
    s.create_session()
    status_update_files = f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/Status Update Files Shopify'
    status_update_files_df = azs.read_delta_table(status_update_files)
    status_update_files_df = status_update_files_df[status_update_files_df['status'] == 'Success']
    success_import = f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/Status Import Shopify'
    success_import_df = azs.read_delta_table(success_import)
    success_import_df = success_import_df[success_import_df['status'] == 'Success']
    success_import_df = success_import_df.sort_values('upload_date', ascending=True, ignore_index=True)

    if status_update_files_df is None or status_update_files_df.empty:
        logger.info("No status update files found.")
        logger.info("procced with initial")
        file_to_process = success_import_df['itemname'].tolist()
    else:
        logger.info("status update file tracker exist")
        mask_success = ~success_import_df['itemname'].isin(status_update_files_df['itemname'])
        df_to_process = success_import_df[mask_success]
        file_to_process = df_to_process['itemname'].tolist()

    for i in file_to_process:
        try:
            logger.info(f'Processing file: {i}')
            temp_dir = get_temp_dir()
            local_path  = temp_dir #'/tmp/'
            
            csv_path_local = f'{local_path}/import150.csv'
            jsonl_path_local= f'{local_path}/bulk_op_vars.jsonl'
                ##JSONL
            azs.download_blobs_in_directory(blob_prefix='Files/jsonl files/', local_dir=local_path)
            azs.download_file_blob(blob_path=i, target_path=csv_path_local)
            ##CSV

            # xyz = azs.blob_to_csv(i)
            xyz = pd.read_csv(csv_path_local)
            if xyz is None or xyz.empty:
                logger.error(f'Failed to read file or file is empty: {i}')
                raise ValueError(f'File {i} could not be read or is empty')
            

            xyz_handle = xyz['Handle'].unique().tolist()
            logger.info(f'Processing {len(xyz_handle)} handles from file: {i}')
            # xyz.to_csv(csv_path_local, index=False)
            logger.info(f'CSV file with item name {i} saved to local')

            data = {
                'itemname': [f'{i}'],
                "upload_date": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                'status': 'Success'
            }
            
            ## Update Files
            logger.info(f'Starting update files for {i}')
            s.a_update_files_for_import(csv_file_path=csv_path_local,jsonl_file_path=jsonl_path_local, bulk=False, max_workers=4)
            # s.update_files_for_import(df_csv=xyz,jsonl_file_path=jsonl_path_local, bulk=False)
            #append dictionary
            logger.info(f'Update files for {i} completed successfully')
            status_df = pd.DataFrame(data)
            current_date = datetime.now().strftime('%Y-%m-%d_%H-%M-%S')
            logger.info(f'Updating status for {i} to the DataFrame')
            azs.upsert_delta_table(status_df, target_path=status_update_files, key_col='itemname')
        except Exception as e:
            logger.info(f'Error processing file: {i}. Error details: {str(e)}')
            logger.error(f'Error processing file: {i}. Error details: {str(e)}')
            data = {
                'itemname': [f'{i}'],
                "upload_date": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                'status': 'Failed',

            }
            status_df = pd.DataFrame(data)
            current_date = datetime.now().strftime('%Y-%m-%d_%H-%M-%S')
            azs.upsert_delta_table(status_df, target_path=status_update_files, key_col='itemname')
            logger.info(f'File {i} could not be processed due to an error: {str(e)}')
            raise ValueError(f'File {i} could not be processed due to an error: {str(e)}')
        
def delete_task():
     # ## DELETE ITEM IF EXIST
                #     # =========================== Delete Products By Handle ============================
                # # handles = ['christmas-gift-electric-ride-on-toy-car-for-kids-12v-battery-powered-with-remote-control']
                # # s.delete_products_by_handle(handles=handles)
                # df = pd.read_csv(csv_path_local)
                # df = df.drop_duplicates(subset=['Handle'], keep='first')
    load_dotenv()
    ACCOUNT_NAME = os.getenv('ACCOUNT_NAME')
    CONTAINER_NAME = os.getenv('CONTAINER_NAME')
    ACCOUNT_KEY = os.getenv('ACCOUNT_KEY')
    store_name=os.getenv('STORE_NAME')
    access_token=os.getenv('ACCESS_TOKEN')
    api_version=os.getenv('SHOPIFY_API_VERSION')
    # ============================== Create Session ====================================
    s = ShopifyApp(
        store_name=os.getenv('STORE_NAME'),
        access_token=os.getenv('ACCESS_TOKEN'),
        api_version=os.getenv('SHOPIFY_API_VERSION'),
        log_file_path=os.getenv('LOG_FILE_PATH')  # Optional: Set via env var
    )

    logger = logging.getLogger('shopify')
    logger.info(f"Store Name: {store_name}")
    logger.info(f"Access Token: {access_token}")
    logger.info(f"API Version: {api_version}")
    s.create_session()

    df = azs.blob_to_csv(('Files/Suspect Deleted/'))
    df = df.drop_duplicates(subset=['Handle'], keep='first')
    handles_list = df['Handle'].tolist()
    
    # # Delete products with max 8 concurrent threads
    max_workers = 8
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        # Submit all tasks
        future_to_handle = {executor.submit(s.delete_products_by_handle, [handle]): handle 
                           for handle in handles_list}
        
        # Process completed tasks
        for future in as_completed(future_to_handle):
            handle = future_to_handle[future]
            try:
                future.result()
                logger.info(f"Successfully deleted product with handle: {handle}")
            except Exception as exc:
                logger.error(f"Product {handle} generated an exception: {exc}")
            # Optional: Add a small delay to avoid rate limiting
            time.sleep(0.5)

def daily_delete_task():
     # ## DELETE ITEM IF EXIST
                #     # =========================== Delete Products By Handle ============================
                # # handles = ['christmas-gift-electric-ride-on-toy-car-for-kids-12v-battery-powered-with-remote-control']
                # # s.delete_products_by_handle(handles=handles)
                # df = pd.read_csv(csv_path_local)
                # df = df.drop_duplicates(subset=['Handle'], keep='first')
    load_dotenv()

    ACCOUNT_NAME = os.getenv('ACCOUNT_NAME')
    CONTAINER_NAME = os.getenv('CONTAINER_NAME')
    ACCOUNT_KEY = os.getenv('ACCOUNT_KEY')
    store_name=os.getenv('STORE_NAME')
    access_token=os.getenv('ACCESS_TOKEN')
    api_version=os.getenv('SHOPIFY_API_VERSION')
    logger = logging.getLogger('shopify')
    logger.info(f"Store Name: {store_name}")
    logger.info(f"Access Token: {access_token}")
    logger.info(f"API Version: {api_version}")
    
    # ============================== Create Session ====================================
    s = ShopifyApp(
        store_name=os.getenv('STORE_NAME'),
        access_token=os.getenv('ACCESS_TOKEN'),
        api_version=os.getenv('SHOPIFY_API_VERSION'),
        log_file_path=os.getenv('LOG_FILE_PATH')  # Optional: Set via env var
    )
    s.create_session()

    def sort_blob_chunks(blob_list):
        """
        Sorts a list of blob filenames by the numeric value in the filename (e.g. _chunk_1.csv, _chunk_10.csv).
        """
        def extract_number(blob_name):
            match = re.search(r'_chunk_(\d+)\.csv$', blob_name)
            return int(match.group(1)) if match else float('inf')
        return sorted(blob_list, key=extract_number)
    ACCOUNT_NAME = os.getenv('ACCOUNT_NAME')
    CONTAINER_NAME = os.getenv('CONTAINER_NAME')
    ACCOUNT_KEY = os.getenv('ACCOUNT_KEY')

    target_path = f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/Status Import Shopify'
    success_list = azs.read_delta_table(target_path)
    itempath = 'Files/Final Import Shopify/'
    list_item = azs.list_blobs_in_directory(itempath)
    list_item = sort_blob_chunks(list_item)
    df_list_item = pd.DataFrame(columns=['itemname'])
    for i in list_item:
        if i.endswith('.csv'):
            data = {
                'itemname': i
            }
            df_list_item = pd.concat([df_list_item, pd.DataFrame([data])], ignore_index=True)

    if success_list is None or success_list.empty or len(success_list) == 0:
        logger.info('No successful items found, processing all items.')
        df_to_process = df_list_item
    else:
        success_list = success_list[success_list['status'] == 'Success']
        mask_success = ~df_list_item['itemname'].isin(success_list['itemname'])
        df_to_process = df_list_item[mask_success]
        logger.info(f'Processing {len(df_to_process)} items that are not in the success list.')
        #start file
        if len(df_to_process) > 0:
            logger.info(f'Starting processing for {df_to_process["itemname"].iloc[0]}')
    list_item_to_process = df_to_process['itemname'].head(1).tolist()

    target_path = f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/Status Import Shopify'
    for i in list_item_to_process:
        if i.endswith('.csv'):
            try:
                logger.info(f'Processing file: {i}')
                temp_dir = get_temp_dir()
                local_path  = temp_dir #'/tmp/'
                
                csv_path_local = f'{local_path}/import150.csv'
                jsonl_path_local= f'{local_path}/bulk_op_vars.jsonl'
                ##JSONL
                azs.download_blobs_in_directory(blob_prefix='Files/jsonl files/', local_dir=local_path)

                ##CSV
                xyz = azs.blob_to_csv(f'{i}')
                if xyz is None or xyz.empty:
                    logger.error(f'Failed to read file or file is empty: {i}')
                    raise ValueError(f'File {i} could not be read or is empty')
                
                xyz_handle = xyz['Handle'].unique().tolist()
                logger.info(f'Processing {len(xyz_handle)} handles from file: {i}')
                xyz.to_csv(csv_path_local, index=False)
                logger.info(f'CSV file with item name {i} saved to local')

                # ## DELETE ITEM IF EXIST
                #     # =========================== Delete Products By Handle ============================
                # # handles = ['christmas-gift-electric-ride-on-toy-car-for-kids-12v-battery-powered-with-remote-control']
                # # s.delete_products_by_handle(handles=handles)
                df = pd.read_csv(csv_path_local)
                df = df.drop_duplicates(subset=['Handle'], keep='first')
                handles_list = df['Handle'].tolist()
                
                # # # Delete products with max 8 concurrent threads
                max_workers = 8
                with ThreadPoolExecutor(max_workers=max_workers) as executor:
                    # Submit all tasks
                    future_to_handle = {executor.submit(s.delete_products_by_handle, [handle]): handle 
                                       for handle in handles_list}
                    
                    # Process completed tasks
                    for future in as_completed(future_to_handle):
                        handle = future_to_handle[future]
                        try:
                            future.result()
                            logger.info(f"Successfully deleted product with handle: {handle}")
                        except Exception as exc:
                            logger.error(f"Product {handle} generated an exception: {exc}")
                        # Optional: Add a small delay to avoid rate limiting
                        time.sleep(0.5)

                data = {
                    'itemname': [f'{i}'],
                    "upload_date": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    'status': 'Success'
                }
                ## Bulk Import
                #append dictionary

            except Exception as e:
                logger.error(f'Error processing file: {i}. Error details: {str(e)}')
                data = {
                    'itemname': [f'{i}'],
                    "upload_date": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    'status': 'failed',

                }
                status_df = pd.DataFrame(data)
                current_date = datetime.now().strftime('%Y-%m-%d_%H-%M-%S')
                raise ValueError(f'File {i} could not be processed due to an error: {str(e)}')

        logger.info(f'Total items processed: {len(list_item_to_process)}')


def main_task():
    # Usage
    load_dotenv()
    store_name=os.getenv('STORE_NAME')
    access_token=os.getenv('ACCESS_TOKEN')
    api_version=os.getenv('SHOPIFY_API_VERSION')
    # ============================== Create Session ====================================
    s = ShopifyApp(
        store_name=os.getenv('STORE_NAME'),
        access_token=os.getenv('ACCESS_TOKEN'),
        api_version=os.getenv('SHOPIFY_API_VERSION'),
        log_file_path=os.getenv('LOG_FILE_PATH')  # Optional: Set via env var
    )


    logger = logging.getLogger('shopify')
    logger.info(f"Store Name: {store_name}")
    logger.info(f"Access Token: {access_token}")
    logger.info(f"API Version: {api_version}")
    s.create_session()

    def sort_blob_chunks(blob_list):
        """
        Sorts a list of blob filenames by the numeric value in the filename (e.g. _chunk_1.csv, _chunk_10.csv).
        """
        def extract_number(blob_name):
            match = re.search(r'_chunk_(\d+)\.csv$', blob_name)
            return int(match.group(1)) if match else float('inf')
        return sorted(blob_list, key=extract_number)
    ACCOUNT_NAME = os.getenv('ACCOUNT_NAME')
    CONTAINER_NAME = os.getenv('CONTAINER_NAME')
    ACCOUNT_KEY = os.getenv('ACCOUNT_KEY')

    target_path = f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/Status Import Shopify'
    success_list = azs.read_delta_table(target_path)
    itempath = 'Files/Final Import Shopify/'
    list_item = azs.list_blobs_in_directory(itempath)
    list_item = sort_blob_chunks(list_item)
    df_list_item = pd.DataFrame(columns=['itemname'])
    for i in list_item:
        if i.endswith('.csv'):
            data = {
                'itemname': i
            }
            df_list_item = pd.concat([df_list_item, pd.DataFrame([data])], ignore_index=True)

    if success_list is None or success_list.empty or len(success_list) == 0:
        logger.info('No successful items found, processing all items.')
        df_to_process = df_list_item
    else:
        success_list = success_list[success_list['status'] == 'Success']
        mask_success = ~df_list_item['itemname'].isin(success_list['itemname'])
        df_to_process = df_list_item[mask_success]
        logger.info(f'Processing {len(df_to_process)} items that are not in the success list.')
        #start file
        if len(df_to_process) > 0:
            logger.info(f'Starting processing for {df_to_process["itemname"].iloc[0]}')
    list_item_to_process = df_to_process['itemname'].head(1).tolist()

    target_path = f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/Status Import Shopify'
    for i in list_item_to_process:
        if i.endswith('.csv'):
            try:
                logger.info(f'Processing file: {i}')
                temp_dir = get_temp_dir()
                local_path  = temp_dir #'/tmp/'
                
                csv_path_local = f'{local_path}/import150.csv'
                jsonl_path_local= f'{local_path}/bulk_op_vars.jsonl'
                ##JSONL
                azs.download_blobs_in_directory(blob_prefix='Files/jsonl files/', local_dir=local_path)

                ##CSV
                xyz = azs.blob_to_csv(f'{i}')
                if xyz is None or xyz.empty:
                    logger.error(f'Failed to read file or file is empty: {i}')
                    raise ValueError(f'File {i} could not be read or is empty')
                
                xyz_handle = xyz['Handle'].unique().tolist()
                logger.info(f'Processing {len(xyz_handle)} handles from file: {i}')
                xyz.to_csv(csv_path_local, index=False)
                logger.info(f'CSV file with item name {i} saved to local')

                # ## DELETE ITEM IF EXIST
                #     # =========================== Delete Products By Handle ============================
                # # handles = ['christmas-gift-electric-ride-on-toy-car-for-kids-12v-battery-powered-with-remote-control']
                # # s.delete_products_by_handle(handles=handles)
                # df = pd.read_csv(csv_path_local)
                # df = df.drop_duplicates(subset=['Handle'], keep='first')
                # handles_list = df['Handle'].tolist()
                
                # # # Delete products with max 8 concurrent threads
                # max_workers = 8
                # with ThreadPoolExecutor(max_workers=max_workers) as executor:
                #     # Submit all tasks
                #     future_to_handle = {executor.submit(s.delete_products_by_handle, [handle]): handle 
                #                        for handle in handles_list}
                    
                #     # Process completed tasks
                #     for future in as_completed(future_to_handle):
                #         handle = future_to_handle[future]
                #         try:
                #             future.result()
                #             logger.info(f"Successfully deleted product with handle: {handle}")
                #         except Exception as exc:
                #             logger.error(f"Product {handle} generated an exception: {exc}")
                #         # Optional: Add a small delay to avoid rate limiting
                #         time.sleep(1)

                data = {
                    'itemname': [f'{i}'],
                    "upload_date": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    'status': 'Success'
                }
                ## Bulk Import
                s.import_bulk_data(csv_file_path=csv_path_local, jsonl_file_path=jsonl_path_local, locationId='gid://shopify/Location/47387978')  # prod')
                #append dictionary
                status_df = pd.DataFrame(data)
                current_date = datetime.now().strftime('%Y-%m-%d_%H-%M-%S')
                logger.info(f'Updating status for {i} to the DataFrame')
                azs.upsert_delta_table(status_df, target_path=target_path, key_col='itemname')
            except Exception as e:
                logger.error(f'Error processing file: {i}. Error details: {str(e)}')
                data = {
                    'itemname': [f'{i}'],
                    "upload_date": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    'status': 'failed',

                }
                status_df = pd.DataFrame(data)
                current_date = datetime.now().strftime('%Y-%m-%d_%H-%M-%S')
                azs.upsert_delta_table(status_df, target_path=target_path, key_col='itemname')
                raise ValueError(f'File {i} could not be processed due to an error: {str(e)}')

        logger.info(f'Total items processed: {len(list_item_to_process)}')

def status_import_files():
    ACCOUNT_NAME = os.getenv('ACCOUNT_NAME')
    CONTAINER_NAME = os.getenv('CONTAINER_NAME')
    status_import_files = f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/Status Import Shopify/'
    c = azs.read_delta_table(status_import_files)
    if c is None or c.empty:
        logger.info("No status import files found.")
        return
    else:
        logger.info(c)
        logger.info(f'Successfully process {c.shape[0]} files')
        logger.info(f'Successfully process {c[c["status"] == "Success"].shape[0]} files')
        logger.info(f'Failed process {c[c["status"] == "failed"].shape[0]} files')
        

def status_update_files():
    ACCOUNT_NAME = os.getenv('ACCOUNT_NAME')
    CONTAINER_NAME = os.getenv('CONTAINER_NAME')
    status_update_files = f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/Status Update Files Shopify'
    c = azs.read_delta_table(status_update_files)
    if c is None or c.empty:
        logger.info("No status update files found.")
        return
    else:
        logger.info(c)
        logger.info(f'Successfully process {c.shape[0]} files')    
        logger.info(f'Successfully process {c[c["status"] == "Success"].shape[0]} files')
        logger.info(f'Failed process {c[c["status"] == "failed"].shape[0]} files')
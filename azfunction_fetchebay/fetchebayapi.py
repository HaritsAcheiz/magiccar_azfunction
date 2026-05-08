import logging
import pandas as pd
import asyncio
import os
import time
import sys
import argparse
import math
from dotenv import load_dotenv
from ebayapi import EbayAPI
from utils import azure_storage_utility as azs  
from httpx import AsyncClient
from tqdm import tqdm
from datetime import datetime

logger = logging.getLogger(__name__)

load_dotenv()
container_name = os.getenv('CONTAINER_NAME')
account_name = os.getenv('ACCOUNT_NAME')
search_summary_path = f"abfs://{container_name}@{account_name}.dfs.core.windows.net/Files/Raw Detail/Search Summary"
item_detail_path = f"abfs://{container_name}@{account_name}.dfs.core.windows.net/Files/Raw Detail/Item Detail"
existing_item_detail = f"abfs://{container_name}@{account_name}.dfs.core.windows.net/Files/Raw Detail/Item Detail"
not_found_path = f"abfs://{container_name}@{account_name}.dfs.core.windows.net/Files/Raw Detail/Not Found"
current_date = datetime.now().strftime('%Y-%m-%d')


logger.info("Starting eBay to Shopify data processing")

CATEGORY_ID = '19072' 
SEARCH_LIMIT = 200
MAX_CONCURRENT = 12
PRICE_START = 0
PRICE_END = 1000
logger.info(f"Script configured with CATEGORY_ID={CATEGORY_ID}, SEARCH_LIMIT={SEARCH_LIMIT}, MAX_CONCURRENT={MAX_CONCURRENT}")

# Initialize eBay API
eapi = None

def initialize_ebay_api():
    """Initialize eBay API with proper error handling"""
    global eapi
    if eapi is not None:
        return eapi
        
    try:
        logger.info("Authenticating with eBay API...")
        eapi = EbayAPI()
        start_time = time.time()
        try:
            response = eapi.access_token()
            response_json = response.json()
            access_token = response_json['access_token']
            eapi.ebay_access_token = access_token
            logger.info(f"Successfully obtained eBay API access token in {time.time() - start_time:.2f} seconds")
            logger.info(f"Using API key set {eapi.get_current_api_key()['index']}")
            return eapi
        except Exception as e:
            logger.error(f"Failed to authenticate with eBay API: {e}")
            raise
    except Exception as e:
        logger.error(f"Failed to initialize eBay API: {e}")
        raise

def daily_data_summary(search_summary_path=search_summary_path, category_id="19072"):
    logger.info(f"Starting daily data summary collection for category {category_id}...")
    try:
        eapi = initialize_ebay_api()
        start_time = time.time()
        summary_daily = eapi.search(daily_data=True, category_id=category_id, limit=200, all_data=True)
        logger.info(f"Retrieved {len(summary_daily['items'])} items in {time.time() - start_time:.2f} seconds")
        
        df_summary_daily = pd.DataFrame.from_records(summary_daily['items'])
        logger.debug(f"Created DataFrame with {len(df_summary_daily)} rows and {len(df_summary_daily.columns)} columns")

        logger.info("Converting DataFrame to Delta format")

        start_time = time.time()
        azs.upsert_delta_table(
            target_path=search_summary_path,
            df=df_summary_daily,
            # key_col='itemId',
            mode='append',  # Change to append mode for daily summary
        )
        # current_time = datetime.now().strftime('%H:%M:%S')
        # azs.write_parquet_to_blob(
        #     target_path=f"{search_summary_path}/{current_date}/{current_time}.parquet",
        #     df=df_summary_daily,
            
        # )
        logger.info(f"Successfully upserted data to Delta Lake '{search_summary_path}' in {time.time() - start_time:.2f} seconds")

        azs.delta_table_cleanup(path=search_summary_path)  
        return df_summary_daily
    except Exception as e:
        logger.error(f"Error in daily_data_summary: {e}", exc_info=True)
        raise

async def initial_search_summary():
    """Main process that handles authentication, search, and saving results"""
    logger.info("Starting eBay data retrieval process...")
    
    try:
        # Initialize eBay API
        eapi = initialize_ebay_api()
        
        sem_limit = asyncio.Semaphore(MAX_CONCURRENT)
        
        # Use the asearch method from EbayAPI class
        async with AsyncClient() as aclient:
            logger.info("Initializing price-segmented search...")
            
            try:
                result = await eapi.search_with_price_segmentation(
                    aclient=aclient,
                    sem_limit=sem_limit,
                    category_id=CATEGORY_ID,
                    limit=SEARCH_LIMIT,
                    price_start=PRICE_START,
                    price_end=PRICE_END,
                    price_increment=5,
                    sort="price"  
                )
                
                logger.info("Search completed")
            except Exception as e:
                if "All API keys hit rate limit" in str(e):
                    logger.error("All API keys have hit rate limits. Cannot continue.")
                    return
                raise
                
            logger.info(f"Price-segmented search retrieved {len(result['items'])} total items")
            
            if result['items']:
                df = pd.DataFrame.from_records(result['items'])
                logger.debug(f"Created DataFrame with {len(df)} rows and {len(df.columns)} columns")
                # change process from upsert to append to staging
                azs.upsert_delta_table(
                    target_path=search_summary_path,
                    df=df,
                    # key_col='itemId',
                    mode='append',  # Change to append mode for initial summary
                )
                current_time = datetime.now().strftime('%H:%M:%S')
                # azs.write_parquet_to_blob(
                #     target_path=f"{search_summary_path}/{current_date}/{current_time}.parquet",
                #     df=df,
                    
                # )
                azs.delta_table_cleanup(path=search_summary_path)
                logger.info(f"First few item IDs: {', '.join(df['itemId'].head(5).tolist())}")
            else:
                logger.warning("No items were retrieved from the search")
    
    except Exception as e:
        logger.error(f"Error in main process: {str(e)}", exc_info=True)
        raise
    
    logger.info("eBay data retrieval completed")

async def detail_data_raw(limit=300):
    """
    Fetch and process eBay item details in batches with intelligent rate limit management.
    
    Args:
        limit: Total number of items to process
    """
    logger.info(f"Starting detail data collection with total limit {limit}...")
    azs.delta_table_cleanup(path=item_detail_path)
    try:
        # Initialize eBay API
        eapi = initialize_ebay_api()
        
        # Check initial rate limits
        initial_total_available = None
        
        # Only check rate limits if we have multiple API keys or need to verify availability
        if len(eapi.api_keys) > 1 or limit > 1000:
            logger.info("Checking initial rate limits for all API keys...")
            initial_limits = eapi.check_all_keys_rate_limits()
            
            if not initial_limits:
                logger.error("Could not retrieve rate limits. Aborting.")
                return 0, 0
            
            initial_total_available = sum(rl['remaining'] for rl in initial_limits)
            logger.info(f"Total available API calls: {initial_total_available}")
            
            if initial_total_available == 0:
                logger.error("No API calls remaining on any key. Try again after rate limit reset.")
                for rl in initial_limits:
                    logger.info(f"  API key {rl['api_key_index']} resets at: {rl['reset']}")
                return 0, 0
            
            # Don't adjust the user's requested limit, but log a warning
            if initial_total_available < limit:
                logger.warning(f"User requested {limit} items but only {initial_total_available} API calls available. Will process as many as possible.")
            
            logger.info(f"Available API keys and their limits:")
            for rl in initial_limits:
                logger.info(f"  API key {rl['api_key_index']}: {rl['remaining']}/{rl['limit']} calls remaining")
        else:
            # For small requests or single API key, just check current key
            logger.info("Using current API key without full rate limit check")
            rate_limit = eapi.get_rate_limits()
            if rate_limit:
                initial_total_available = rate_limit['remaining']
                if rate_limit['remaining'] < limit:
                    logger.warning(f"Current API key has {rate_limit['remaining']} calls remaining, but user requested {limit}")
                    if len(eapi.api_keys) > 1:
                        # Check all keys to get total available
                        all_limits = eapi.check_all_keys_rate_limits()
                        if all_limits:
                            initial_total_available = sum(rl['remaining'] for rl in all_limits)
                            logger.info(f"Total available across all keys: {initial_total_available}")
        
        # Calculate batch sizes based on rate limits
        batch_size = min(max(math.ceil(limit / 500), 2000), 5000)
        
        logger.info(f"Processing up to {limit} items")
        
        processed_total = 0
        successful_total = 0
        not_found_total = 0
        
        # Continue processing until we've used all available API calls or reached the limit
        while processed_total < limit:
            # Calculate remaining items to process
            remaining_requested = limit - processed_total
            if remaining_requested <= 0:
                break
                
            # Check current available API calls across all keys
            current_available = 0
            rate_limits_by_key = {}
            
            if len(eapi.api_keys) > 1:
                # Check rate limits for all keys
                current_limits = eapi.check_all_keys_rate_limits()
                if current_limits:
                    for rl in current_limits:
                        rate_limits_by_key[rl['api_key_index']] = rl['remaining']
                    current_available = sum(rl['remaining'] for rl in current_limits)
                    logger.info(f"Current total available API calls: {current_available}")
                    for key_idx, remaining in rate_limits_by_key.items():
                        if remaining > 0:
                            logger.info(f"  API key {key_idx}: {remaining} calls remaining")
            else:
                # Single key - just check current
                rate_limit = eapi.get_rate_limits()
                if rate_limit:
                    current_available = rate_limit['remaining']
                    rate_limits_by_key[eapi.get_current_api_key()['index']] = current_available
                    
            if current_available == 0:
                logger.warning("No API calls remaining on any key. Stopping batch processing.")
                break
            
            # Find the key with most remaining calls
            if rate_limits_by_key:
                best_key_idx = max(rate_limits_by_key.items(), key=lambda x: x[1])[0]
                best_key_remaining = rate_limits_by_key[best_key_idx]
                
                # Switch to the best key if needed
                if best_key_remaining > 0:
                    for i, api_key in enumerate(eapi.api_keys):
                        if api_key['index'] == best_key_idx:
                            if eapi.active_api_key_index != i:
                                eapi.active_api_key_index = i
                                if api_key['index'] in eapi.access_tokens:
                                    eapi.ebay_access_token = eapi.access_tokens[api_key['index']]
                                else:
                                    eapi.ebay_access_token = None
                            break
                    
                    # Calculate batch size based on what this key can handle
                    batch_limit = min(batch_size, remaining_requested, best_key_remaining, current_available)
                else:
                    logger.error("No API key has remaining calls")
                    break
            else:
                batch_limit = min(batch_size, remaining_requested, current_available)
            
            logger.info(f"Processing batch: Requested={remaining_requested}, Current key can handle={best_key_remaining if 'best_key_remaining' in locals() else 'N/A'}, Processing={batch_limit}")
            
            if batch_limit <= 0:
                break
            
            current_key = eapi.get_current_api_key()
            
            logger.info(f"Starting batch with {batch_limit} items")
            logger.info(f"Using API key: {current_key['index']}")
            
            batch_start_time = time.time()
            
            try:
                async with AsyncClient() as aclient:
                    sem = asyncio.Semaphore(MAX_CONCURRENT)
                    
                    try:
                        details, not_found_items = await eapi.aget_detail_id(
                            aclient=aclient,
                            sem_limit=sem,
                            not_found_path=not_found_path,
                            targetexists=True,
                            id_column='itemId',
                            limit=batch_limit
                        )
                        
                        batch_duration = time.time() - batch_start_time
                        logger.info(f"Batch completed:")
                        logger.info(f"- Retrieved {len(details)} successful items")
                        logger.info(f"- Found {len(not_found_items)} not found items")
                        logger.info(f"- Time taken: {batch_duration:.2f} seconds")
                        
                    except Exception as e:
                        logger.error(f"Error in batch: {str(e)}")
                        details = []
                        not_found_items = []
                    
                    if details:
                        df_details = pd.DataFrame.from_records(details)
                        
                        try:
                            upsert_start_time = time.time()
                            azs.upsert_delta_table(
                                target_path=item_detail_path,
                                df=df_details,
                                mode='append',
                            )
                            upsert_duration = time.time() - upsert_start_time
                            logger.info(f"Successfully upserted {len(df_details)} details to Delta table in {upsert_duration:.2f} seconds")
                            
                            successful_total += len(details)
                        except Exception as e:
                            logger.error(f"Error while upserting data to Delta table: {e}", exc_info=True)
                    
                    # Process not found items
                    if not_found_items:
                        try:
                            not_found_df = pd.DataFrame({
                                'itemId': not_found_items,
                                'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                                'status': 'Not Found (404)',
                                'batch': f'Batch {processed_total // batch_size + 1}'
                            })
                            
                            upsert_start_time = time.time()
                            azs.upsert_delta_table(
                                target_path=not_found_path,
                                df=not_found_df,
                                mode='append',
                            )
                            
                            upsert_duration = time.time() - upsert_start_time
                            logger.info(f"Successfully recorded {len(not_found_items)} not found items in {upsert_duration:.2f} seconds")
                            
                            not_found_total += len(not_found_items)
                        except Exception as e:
                            logger.error(f"Error while saving not found items: {e}", exc_info=True)
                    
                    if not details and not not_found_items:
                        logger.warning(f"No details were fetched or all items already exist in target tables")
                    
                    processed_total += batch_limit
                    
                    # Check if we should continue
                    if processed_total < limit:
                        # Check if there are more API calls available
                        quick_check = eapi.get_rate_limits()
                        if quick_check and quick_check['remaining'] == 0:
                            # Current key exhausted, check if other keys have calls
                            if len(eapi.api_keys) > 1:
                                other_keys_have_calls = False
                                for i, api_key in enumerate(eapi.api_keys):
                                    if i != eapi.active_api_key_index:
                                        # Temporarily switch to check
                                        old_idx = eapi.active_api_key_index
                                        old_token = eapi.ebay_access_token
                                        eapi.active_api_key_index = i
                                        if api_key['index'] in eapi.access_tokens:
                                            eapi.ebay_access_token = eapi.access_tokens[api_key['index']]
                                        else:
                                            eapi.ebay_access_token = None
                                        
                                        check = eapi.get_rate_limits()
                                        if check and check['remaining'] > 0:
                                            other_keys_have_calls = True
                                            logger.info(f"Current key exhausted, but API key {api_key['index']} has {check['remaining']} calls available")
                                        
                                        # Restore if we're not using this key
                                        if not other_keys_have_calls:
                                            eapi.active_api_key_index = old_idx
                                            eapi.ebay_access_token = old_token
                                        
                                        if other_keys_have_calls:
                                            break
                                
                                if not other_keys_have_calls:
                                    logger.info("All API keys exhausted")
                                    break
                        
                        # Small wait between batches
                        wait_time = 1
                        logger.info(f"Waiting {wait_time} seconds before next batch")
                        await asyncio.sleep(wait_time)
                        
            except Exception as e:
                logger.error(f"Error processing batch: {e}", exc_info=True)
                # Continue to next batch instead of breaking
                processed_total += batch_limit
        
        # Final summary
        logger.info("=" * 50)
        logger.info("Detail data collection summary:")
        logger.info(f"- User requested: {limit} items")
        if initial_total_available:
            logger.info(f"- Initial API calls available: {initial_total_available}")
        logger.info(f"- Total attempted: {processed_total} items")
        logger.info(f"- Successfully processed: {successful_total} items")
        logger.info(f"- Not found items: {not_found_total} items")
        
        azs.delta_table_cleanup(path=item_detail_path)
        azs.delta_table_cleanup(path=not_found_path)

        # Final rate limit check
        if len(eapi.api_keys) > 1:
            logger.info("Final rate limit status:")
            final_limits = eapi.check_all_keys_rate_limits()
            if final_limits:
                for rl in final_limits:
                    used = rl['limit'] - rl['remaining']
                    logger.info(f"  API key {rl['api_key_index']}: Used {used} calls, {rl['remaining']}/{rl['limit']} remaining")
        
        return successful_total, not_found_total
        
    except Exception as e:
        logger.error(f"Error in detail_data_raw: {e}", exc_info=True)
        raise

# Create parser for command line arguments
def parse_args():
    parser = argparse.ArgumentParser(description='eBay to Shopify data processing script')
    parser.add_argument('--dailydata', action='store_true', help='Run only the daily data summary collection')
    parser.add_argument('--detaildata', action='store_true', help='Run only the detail data collection')
    parser.add_argument('--category', type=str, default="19072", help='eBay category ID')
    parser.add_argument('--limit', type=int, default=300, help='Limit for detail data retrieval')
    parser.add_argument('--initialsummary', action='store_true', help='Initial Data Summary to Process')
    return parser.parse_args()

if __name__ == "__main__":
    try:
        args = parse_args()
        logger.info("Script execution started")
        
        # Log command line arguments
        logger.info(f"Command line arguments: dailydata={args.dailydata}, detaildata={args.detaildata}, "
                   f"category={args.category}, limit={args.limit}")
        
        # Execute functions based on provided arguments
        if args.dailydata and args.detaildata:
            logger.info("Running both daily data and detail data collection")
            daily_data_summary(search_summary_path, args.category)
            asyncio.run(detail_data_raw(args.limit))
        elif args.initialsummary:
            logger.info("Running initial summary data collection")
            asyncio.run(initial_search_summary())
        elif args.dailydata:
            logger.info("Running daily data collection only")
            daily_data_summary(search_summary_path, args.category)
        elif args.detaildata:
            logger.info("Running detail data collection only")
            asyncio.run(detail_data_raw(args.limit))
        else:
            logger.info("No specific task flag provided, running both daily data and detail data collection")
            daily_data_summary(search_summary_path, args.category)
            asyncio.run(detail_data_raw( args.limit))
            
        logger.info("Script execution completed successfully")
    except Exception as e:
        logger.critical(f"Script execution failed: {e}", exc_info=True)
        sys.exit(1)
        if args.dailydata and args.detaildata:
            logger.info("Running both daily data and detail data collection")
            daily_data_summary(search_summary_path, args.category)
            asyncio.run(detail_data_raw(args.limit))
        elif args.initialsummary:
            logger.info("Running initial summary data collection")
            asyncio.run(initial_search_summary())
        elif args.dailydata:
            logger.info("Running daily data collection only")
            daily_data_summary(search_summary_path, args.category)
        elif args.detaildata:
            logger.info("Running detail data collection only")
            asyncio.run(detail_data_raw(args.limit))
        else:
            logger.info("No specific task flag provided, running both daily data and detail data collection")
            daily_data_summary(search_summary_path, args.category)
            asyncio.run(detail_data_raw( args.limit))
            
        logger.info("Script execution completed successfully")
    except Exception as e:
        logger.critical(f"Script execution failed: {e}", exc_info=True)
        sys.exit(1)
        logger.info(f"Command line arguments: dailydata={args.dailydata}, detaildata={args.detaildata}, "
                   f"spreadsheet={args.spreadsheet}, category={args.category}, limit={args.limit}")
        
        # Execute functions based on provided arguments
        if args.dailydata and args.detaildata:
            logger.info("Running both daily data and detail data collection")
            daily_data_summary(  args.category)
            asyncio.run(detail_data_raw(  args.limit))
        elif args.initialsummary:
            logger.info("Running initial summary data collection")
            asyncio.run(initial_search_summary(client))
        elif args.dailydata:
            logger.info("Running daily data collection only")
            daily_data_summary(  args.category)
        elif args.detaildata:
            logger.info("Running detail data collection only")
            asyncio.run(detail_data_raw(  args.limit))
        else:
            # Default behavior - run both if no specific flag is provided
            logger.info("No specific task flag provided, running both daily data and detail data collection")
            daily_data_summary(  args.category)
            asyncio.run(detail_data_raw(  args.limit))
            
        logger.info("Script execution completed successfully")
    except Exception as e:
        logger.critical(f"Script execution failed: {e}", exc_info=True)
        sys.exit(1)

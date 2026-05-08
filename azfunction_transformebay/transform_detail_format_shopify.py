import pandas as pd
import asyncio
import os
import logging
import contextlib
from utils import azure_storage_utility as azs
from title_genai import generate_title
from description_genai import main_desc_progress
from dotenv import load_dotenv


logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

def apply_pricing_logic(row):
    cost = row['Variant Price']
    if row['Product Category'] == 'Unit':
        new_price = cost + 200
    else:
        new_price = cost * 1.75
    logger.debug(f"Applied pricing logic: {cost} -> {new_price} for category {row['Product Category']}")
    return new_price

def generate_variant_sku(df_existing=None, start_sku="25-05267"):
    """
    Generate incremental variant SKUs starting from the max existing SKU or default starter.
    
    Args:
        df_existing (pd.DataFrame, optional): Existing dataframe to find max SKU from
        start_sku (str): Default starting SKU if no existing data
        
    Returns:
        function: Generator function that yields next SKU
        
    Example:
        sku_generator = generate_variant_sku()
        next_sku = next(sku_generator)  # Returns "25-05267" or next increment
    """
    # Find the maximum existing SKU
    max_sku_num = 5267  # Default from starter "25-05267"
    
    if df_existing is not None and 'Variant SKU' in df_existing.columns:
        existing_skus = df_existing['Variant SKU'].dropna()
        logger.info(f"Found {len(existing_skus)} existing SKUs to analyze")
        if not existing_skus.empty:
            # Extract numbers from existing SKUs with pattern XX-XXXXX
            sku_numbers = []
            for sku in existing_skus:
                if isinstance(sku, str) and '-' in sku:
                    try:
                        # Extract the number part after the dash
                        num_part = sku.split('-')[-1]
                        sku_numbers.append(int(num_part))
                    except ValueError:
                        logger.warning(f"Could not parse SKU number from: {sku}")
                        continue
            
            if sku_numbers:
                max_sku_num = max(sku_numbers)
                logger.info(f"Max existing SKU number: {max_sku_num}")

    # Generator function to yield incremental SKUs
    def sku_generator():
        current_num = max_sku_num
        while True:
            current_num += 1
            yield f"25-{current_num:05d}"
    
    logger.info(f"SKU generator initialized, starting from: 25-{max_sku_num + 1:05d}")
    return sku_generator()

def get_unique_barcode(CONTAINER_NAME=os.getenv('CONTAINER_NAME'), ACCOUNT_NAME=os.getenv('ACCOUNT_NAME')):
    """Get a unique barcode from available barcodes """
    logger.info(f"Fetching barcodes from Storage")
    try:
        # Optimization: Only load necessary columns
        df = azs.read_delta_table(f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/Barcode/', columns=['Barcode', 'Status'])
        if df is None:
            logger.warning("No barcode data found, returning empty series")
            return pd.Series(dtype='object')
        available_barcodes = df[df['Status'] != 'Used']['Barcode']
        logger.info(f"Found {len(available_barcodes)} available barcodes out of {len(df)} total")
        return available_barcodes
    except Exception as e:
        logger.error(f"Error fetching barcodes: {str(e)}")
        raise

@contextlib.asynccontextmanager
async def suppress_event_loop_errors():
    """Context manager to suppress event loop closure errors"""
    try:
        yield
    finally:
        # Allow any pending cleanup to complete
        await asyncio.sleep(0.1)

async def run_title_generation():
    logger.info("Starting title generation process")
    async with suppress_event_loop_errors():
        try:
            await generate_title()
            logger.info("Title generation completed successfully")
        except Exception as e:
            logger.error(f"Error in title generation: {str(e)}")
            raise
async def run_description_generation_delta():
    logger.info("Starting description generation process")
    async with suppress_event_loop_errors():
        try:
            await main_desc_progress()
            logger.info("Description generation completed successfully")
        except Exception as e:
            logger.error(f"Error in description generation: {str(e)}")
            raise

def main_progress():
    logger.info("Starting main progress function")
    load_dotenv()
    CONTAINER_NAME = os.getenv('CONTAINER_NAME')
    ACCOUNT_NAME = os.getenv('ACCOUNT_NAME')
    try:
        logger.info("Fetching all available data")
        logger.info("Fetching barcode data")
        df_barcode = get_unique_barcode()
        
        logger.info("Fetching existing Detail Format Shopify data")
        # Optimization: Only load Variant SKU for deduplication
        df_clean = azs.read_delta_table(f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/Detail Format Shopify', columns=['Variant SKU'])
        if df_clean is None:
            logger.warning("No existing Detail Format Shopify data found, initializing empty dataframe")
            df_clean = pd.DataFrame(columns=['Variant SKU'])
        logger.info(f"Loaded {len(df_clean)} existing SKUs")
        
        logger.info("Fetching GenAI data")
        # Optimization: Only load necessary columns for merging
        df_genai = azs.read_delta_table(f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/Detail Format Shopify/GenAI', 
                                     columns=['Handle', 'Title', 'Body (HTML)', 'genTitle_Status', 'genDesc_Status'])
        
        if df_genai is None or df_genai.empty:
            logger.warning("No GenAI data found, running generation tasks...")
            asyncio.run(run_title_generation())
            asyncio.run(run_description_generation_delta())
            # Re-read after generation
            df_genai = azs.read_delta_table(f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/Detail Format Shopify/GenAI',
                                         columns=['Handle', 'Title', 'Body (HTML)', 'genTitle_Status', 'genDesc_Status'])
        
        if df_genai is not None and not df_genai.empty:
            df_genai = df_genai[(df_genai['genTitle_Status'] == 'Success') & (df_genai['genDesc_Status'] == 'Success')]
            logger.info(f"Loaded {len(df_genai)} successful GenAI records")
        else:
            logger.error("No successful GenAI records found. Exiting.")
            return

        logger.info("Fetching raw detail data")
        # Optimization: Column projection for raw detail data is handled by implicit select or loading full if needed
        # but here we load it to merge.
        df_raw_detail = azs.read_delta_table(f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/Detail Format Shopify/Raw Detail Format Shopify')
        if df_raw_detail is None:
            logger.error("No raw detail data found, cannot proceed")
            raise ValueError("Raw detail data is required but not found")
        
        logger.info(f"Processing {len(df_raw_detail)} rows from raw detail data")
        
        # Filtering: Only process items that have GenAI content
        merge_df = pd.merge(
            df_raw_detail,
            df_genai,
            on='Handle',
            how='inner', # Only items with AI content
            suffixes=('', '_genai')
        )
        logger.info(f"Merged with AI content. Result: {len(merge_df)} rows")
        
        if merge_df.empty:
            logger.info("No new items with AI content to process. Exiting.")
            return

        logger.info("Cleaning up merged dataframe columns")
        # Optimization: Drop redundant columns early
        if 'Title_genai' in merge_df.columns:
            merge_df = merge_df.drop(['Title', 'Body (HTML)', 'SEO Title'], axis=1)
            merge_df = merge_df.rename(columns={
                'Body (HTML)_genai': 'Body (HTML)',
                'Title_genai': 'Title',
            })
               

        # Product Category
        logger.info("Applying product category logic")
        merge_df["Product Category"] = merge_df["Variant Price"].apply(
            lambda price: "Unit" if float(price) >= 200 else "Spare parts"
        )

        # SEO Title
        merge_df['SEO Title'] = merge_df['Title']
        
        # Option Columns
        logger.info("Setting up product options")
        merge_df['Option2 Name'] = 'Warranty'
        merge_df['Option2 Value'] = [['None - $0','1 Year Warranty - $89']] * len(merge_df)
        merge_df = merge_df.explode(column='Option2 Value')
        merge_df['Option3 Name'] = 'Custome License Plate'
        merge_df['Option3 Value'] = [['None - $0','Custom License Plate - $39']] * len(merge_df)
        merge_df = merge_df.explode(column='Option3 Value')

        # Apply the function to fill Variant SKU column
        logger.info("Generating variant SKUs")
        sku_gen = generate_variant_sku(merge_df)
        merge_df['Variant SKU'] = [next(sku_gen) for _ in range(len(merge_df))]
        
        # Optimization: Deduplicate against already cleaned data early
        existing_skus = set(df_clean['Variant SKU'].unique())
        merge_df = merge_df[~merge_df['Variant SKU'].isin(existing_skus)].copy()
        logger.info(f"Filtered to {len(merge_df)} truly new variants")
        
        if merge_df.empty:
            logger.info("No new variants to add. Exiting.")
            return

        # Process barcode assignment
        logger.info("Processing barcode assignment")
        if not df_barcode.empty:
            available_barcodes = df_barcode.tolist()
            if len(available_barcodes) >= len(merge_df):
                merge_df['Variant Barcode'] = available_barcodes[:len(merge_df)]
            else:
                logger.warning(f"Insufficient barcodes. Assigned {len(available_barcodes)} of {len(merge_df)} needed.")
                merge_df['Variant Barcode'] = ''
                # Handle cases where we have some but not all barcodes
                barcode_count = min(len(available_barcodes), len(merge_df))
                merge_df.iloc[:barcode_count, merge_df.columns.get_loc('Variant Barcode')] = available_barcodes[:barcode_count]

        final_df = merge_df.assign(CreatedDate=pd.Timestamp.now().strftime('%Y-%m-%d %H:%M:%S'))
        
        # Optimization: Reset index to prevent __index_level_0__ schema conflicts
        final_df = final_df.reset_index(drop=True)

        logger.info(f"Final dataframe prepared with {len(final_df)} rows. Uploading to Delta Table...")
        targetpath = f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/Detail Format Shopify/Detail Format Shopify'
        azs.upsert_delta_table(df=final_df, target_path=targetpath, mode='append', convert_to_str=False)
        logger.info("Transform clean script completed successfully")
        
    except Exception as e:
        logger.error(f"Script failed with error: {str(e)}", exc_info=True)
        raise

    except Exception as e:
        logger.error(f"Error fetching initial data: {str(e)}")
        raise

if __name__ == "__main__":    
    main_progress()





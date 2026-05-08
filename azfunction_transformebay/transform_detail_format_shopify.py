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
        df = azs.read_delta_table(f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/Barcode/')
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
        df_clean = azs.read_delta_table(f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/Detail Format Shopify')
        if df_clean is None:
            logger.warning("No existing Detail Format Shopify data found, initializing empty dataframe")
            df_clean = pd.DataFrame()
        logger.info(f"Loaded {len(df_clean)} rows from Detail Format Shopify data")
        logger.info("Fetching GenAI data")
        df_genai = azs.read_delta_table(f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/GenAI')
        if df_genai is None:
            logger.error("No GenAI data found")
            logger.info("Running title generation to populate GenAI data")
            asyncio.run(run_title_generation())
            logger.info("Running description generation to populate GenAI data")
            asyncio.run(run_description_generation_delta())
            df_genai = pd.DataFrame()
        if not df_genai.empty and 'genTitle_Status' in df_genai.columns:
            df_genai = df_genai[df_genai['genTitle_Status'] == 'Success']
        if not df_genai.empty and 'genDesc_Status' in df_genai.columns:
            df_genai = df_genai[df_genai['genDesc_Status'] == 'Success']
        logger.info(f"Updating Title Data Based on GenAI data")
        asyncio.run(run_title_generation())
        logger.info(f"Updating Description Data Based on GenAI data")
        asyncio.run(run_description_generation_delta())
        logger.info("Fetching GenAI data after generation")
        df_genai = azs.read_delta_table(f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/Detail Format Shopify/GenAI')
        df_genai = df_genai[df_genai['genTitle_Status'] == 'Success']
        df_genai = df_genai[df_genai['genDesc_Status'] == 'Success']
        if df_genai.empty:
            logger.error("No GenAI data found after generation, cannot proceed")
            raise ValueError("GenAI data is required but not found after generation")
        logger.info(f"Loaded {len(df_genai)} rows from GenAI data")
        logger.info("Fetching raw detail data")
        df_raw_detail = azs.read_delta_table(f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/Detail Format Shopify/Raw Detail Format Shopify')
        if df_raw_detail is None:
            logger.error("No raw detail data found, cannot proceed")
            raise ValueError("Raw detail data is required but not found")
        logger.info(f"Processing {len(df_raw_detail)} rows from raw detail data")
        logger.info("Checking Available Title and Description from GenAI data")
        logger.info(f"Filtered GenAI data to {len(df_genai)} rows with successful title and description generation")
        logger.info("Merging raw detail data with GenAI data")

        merge_df = pd.merge(
            df_raw_detail,
            df_genai,
            on='Handle',
            how='left',
            suffixes=('', '_genai')
        )
        logger.info(f"Merged dataframe has {len(merge_df)} rows")
        
        logger.info("Cleaning up merged dataframe columns")
        merge_df = merge_df.drop(['Title', 'Body (HTML)', 'SEO Title'], axis=1)
        merge_df = merge_df.rename(columns={
            'Body (HTML)_genai': 'Body (HTML)',
            'Title_genai': 'Title',
        })
               

        # Product Category
        logger.info("Applying product category logic")
        merge_df["Product Category"] = merge_df["Variant Price"].apply(
            lambda price: "Unit" if price >= 200 else "Spare parts"
        )
        category_counts = merge_df["Product Category"].value_counts()
        logger.info(f"Product categories assigned: {category_counts.to_dict()}")

        # Variant Price
        merge_df["Product Category"] = merge_df["Variant Price"].apply(
            lambda price: "Unit" if price >= 200 else "Spare parts"
        )
        # SEO Title
        merge_df['SEO Title'] = merge_df['Title']
        logger.info("Applied SEO title from main title")
        
        # Option Columns
        logger.info("Setting up product options")
        merge_df['Option2 Name'] = 'Warranty'
        merge_df['Option2 Value'] = [['None - $0','1 Year Warranty - $89']] * len(merge_df)
        merge_df = merge_df.explode(column='Option2 Value')
        merge_df['Option3 Name'] = 'Custome License Plate'
        merge_df['Option3 Value'] = [['None - $0','Custom License Plate - $39']] * len(merge_df)
        merge_df = merge_df.explode(column='Option3 Value')
        logger.info(f"After adding options, dataframe has {len(merge_df)} rows")

        # Apply the function to fill Variant SKU column
        logger.info("Generating variant SKUs")
        sku_gen = generate_variant_sku(merge_df)
        merge_df['Variant SKU'] = [next(sku_gen) for _ in range(len(merge_df))]
        logger.info(f"Generated {len(merge_df)} variant SKUs")

        # Try to get available barcodes with error handling
        logger.info("Processing barcode assignment")
        try:
            if df_clean.empty or 'Variant Barcode' not in df_clean.columns:
                logger.warning("No existing data or missing Variant Barcode column, using all available barcodes")
                available_barcodes = df_barcode.tolist()
            else:
                used_barcodes = df_clean['Variant Barcode'].dropna()
                available_barcodes = df_barcode[~df_barcode.isin(used_barcodes)].tolist()
                logger.info(f"Excluded {len(used_barcodes)} used barcodes")
            
            logger.info(f"Available barcodes: {len(available_barcodes)}")
            
            # Assign unique barcodes to merge_df
            if len(available_barcodes) >= len(merge_df):
                merge_df['Variant Barcode'] = available_barcodes[:len(merge_df)]
                logger.info(f"Successfully assigned {len(merge_df)} barcodes to products")
            else:
                logger.warning(f"Not enough available barcodes. Need {len(merge_df)}, have {len(available_barcodes)}")
                merge_df['Variant Barcode'] = ''
                if available_barcodes:
                    merge_df.loc[:len(available_barcodes)-1, 'Variant Barcode'] = available_barcodes
                    logger.info(f"Assigned {len(available_barcodes)} available barcodes")

        except Exception as e:
            logger.error(f"Error processing barcodes: {str(e)}")
            logger.info("Using all available barcodes as fallback")
            available_barcodes = df_barcode.tolist()
            
            if len(available_barcodes) >= len(merge_df):
                merge_df['Variant Barcode'] = available_barcodes[:len(merge_df)]
                logger.info(f"Successfully assigned {len(merge_df)} barcodes to products")
            else:
                logger.warning(f"Not enough available barcodes. Need {len(merge_df)}, have {len(available_barcodes)}")
                merge_df['Variant Barcode'] = ''
                if available_barcodes:
                    merge_df.loc[:len(available_barcodes)-1, 'Variant Barcode'] = available_barcodes

        logger.info("Reordering columns to final format")
        new_column_order = ['Handle', 'Title', 'Body (HTML)','Vendor', 'Product Category', 'Type', 'Tags', 'Published',
            'Option1 Name', 'Option1 Value', 'Option2 Name', 'Option2 Value',
            'Option3 Name', 'Option3 Value', 'Variant SKU', 'Variant Grams',
            'Variant Inventory Tracker', 'Variant Inventory Qty',
            'Variant Inventory Policy', 'Variant Fulfillment Service',
            'Variant Price', 'Variant Compare At Price',
            'Variant Requires Shipping', 'Variant Taxable', 'Variant Barcode',
            'Image Src', 'Image Position', 'Image Alt Text', 'Gift Card','SEO Title',
            'SEO Description', 'Google Shopping / Google Product Category',
            'Google Shopping / Gender', 'Google Shopping / Age Group',
            'Google Shopping / MPN', 'Google Shopping / Condition',
            'Google Shopping / Custom Product', 'Google Shopping / Custom Label 0',
            'Google Shopping / Custom Label 1', 'Google Shopping / Custom Label 2',
            'Google Shopping / Custom Label 3', 'Google Shopping / Custom Label 4',
            'Collection URL (product.metafields.custom.collection_url)',
            'enable_best_price (product.metafields.custom.enable_best_price)',
            'Google: Custom Product (product.metafields.mm-google-shopping.custom_product)',
            'Product rating count (product.metafields.reviews.rating_count)',
            'Variant Image', 'Variant Weight Unit', 'Variant Tax Code',
            'Cost per item', 'Included / United States', 'Price / United States',
            'Compare At Price / United States', 'Included / International',
            'Price / International', 'Compare At Price / International', 'Status',
            'Video Src', 'Video Name', 'Variants', 'Battery Option Value',
            'Battery Price', 'itemId Ebay', 'CreatedDate', 
            'genTitle_Status', 'genDesc_Status']
        final_df = merge_df.reindex(columns=new_column_order)
        
        try:
            final_df = final_df.drop(['CreatedDate'], axis=1)
            logger.info("Dropped existing CreatedDate column")
        except KeyError:
            logger.warning("CreatedDate column not found, skipping drop.")
        
        final_df = final_df.assign(CreatedDate=pd.Timestamp.now().strftime('%Y-%m-%d %H:%M:%S'))
        mask_final = ~final_df['Variant SKU'].isin(df_clean['Variant SKU'])
        final_df = final_df[mask_final]
        logger.info("Added new CreatedDate timestamp")

        logger.info(f"Final dataframe prepared with {len(final_df)} rows and {len(final_df.columns)} columns")
        logger.info("Uploading to Delta Table")
        targetpath = f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/Detail Format Shopify/Detail Format Shopify'
        azs.upsert_delta_table(df=final_df,target_path=targetpath,mode='append',convert_to_str=False,)
        logger.info("Transform clean script completed successfully")
        
    except Exception as e:
        logger.error(f"Script failed with error: {str(e)}", exc_info=True)
        raise

    except Exception as e:
        logger.error(f"Error fetching initial data: {str(e)}")
        raise

if __name__ == "__main__":    
    main_progress()





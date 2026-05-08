import logging
import os 
import pandas as pd
import re
import ast
from dotenv import load_dotenv
from utils import azure_storage_utility as azs

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)


shopify_schema = {
    "Handle": "",
    "Title": "",
    "Body (HTML)": "",
    "Vendor": "",
    "Product Category": "",
    "Type":"",
    "Tags": "",
    "Published": True,
    "Option1 Name": "",
    "Option1 Value": "",
    "Option2 Name": "",
    "Option2 Value": "",
    "Option3 Name": "",
    "Option3 Value": "",
    "Variant SKU": "",
    "Variant Grams": 0.0,
    "Variant Inventory Tracker": "shopify",
    "Variant Inventory Qty": 0,
    "Variant Inventory Policy": "deny",
    "Variant Fulfillment Service": "manual",
    "Variant Price": 0.0,
    "Variant Compare At Price": 0.0,
    "Variant Requires Shipping": True,
    "Variant Taxable": True,
    "Variant Barcode": "",
    "Image Src": "",
    "Image Position": "",
    "Image Alt Text": "",
    "Gift Card": "",
    "SEO Title": "",
    "SEO Description": "",
    "Google Shopping / Google Product Category": "",
    "Google Shopping / Gender": "",
    "Google Shopping / Age Group": "",
    "Google Shopping / MPN": "",
    "Google Shopping / Condition": "New",
    "Google Shopping / Custom Product": "",
    "Google Shopping / Custom Label 0": "",
    "Google Shopping / Custom Label 1": "",
    "Google Shopping / Custom Label 2": "",
    "Google Shopping / Custom Label 3": "",
    "Google Shopping / Custom Label 4": "",
    "Collection URL (product.metafields.custom.collection_url)": "",
    "enable_best_price (product.metafields.custom.enable_best_price)": True,
    "Google: Custom Product (product.metafields.mm-google-shopping.custom_product)": "",
    "Product rating count (product.metafields.reviews.rating_count)": "",
    "Variant Image": "",
    "Variant Weight Unit": "lb",
    "Variant Tax Code": "",
    "Cost per item": 0.0,
    "Included / United States": True,
    "Price / United States": "",
    "Compare At Price / United States": "",
    "Included / International": "",
    "Price / International": "",
    "Compare At Price / International": "",
    "Status":"active",
    "Video Src": "",
    "Video Name": "",
    "Variants": "",
    "Battery Option Value": "",
    "Battery Price": "",
    "itemId Ebay": "",
    "CreatedDate": ""
}

def safe_eval(val):
    """Safely evaluate a string representation of a Python literal."""
    if pd.isna(val) or val == '':
        return val
    if isinstance(val, str):
        try:
            return ast.literal_eval(val)
        except (ValueError, SyntaxError):
            logger.debug(f"Failed to evaluate string: {val[:50]}...")
            return val
    return val

def extract_from_dict(data, key, default=''):
    """Extract value from dictionary-like data."""
    if pd.isna(data) or data == '':
        return default
    
    # If it's a string representation of a dict, try to parse it
    if isinstance(data, str):
        try:
            data = ast.literal_eval(data)
        except (ValueError, SyntaxError):
            logger.debug(f"Failed to parse dict from string for key {key}")
            return default
    
    # If it's a dict, extract the key
    if isinstance(data, dict):
        return data.get(key, default)
    
    return default

def extract_price_value(price_data):
    """Extract numeric price value from price data."""
    if pd.isna(price_data) or price_data == '':
        return 0.0
    
    # Try to parse as dict first
    price_dict = safe_eval(price_data)
    if isinstance(price_dict, dict):
        return float(price_dict.get('value', 0.0))
    
    # Try to extract number from string
    if isinstance(price_data, str):
        match = re.search(r'[\d.]+', price_data)
        if match:
            return float(match.group())
    
    # Try direct conversion
    try:
        return float(price_data)
    except (ValueError, TypeError):
        logger.warning(f"Could not extract price from: {price_data}")
        return 0.0

def extract_image_url(image_data):
    """Extract image URL from image data."""
    if pd.isna(image_data) or image_data == '':
        return ''
    
    # Try to parse as dict
    image_dict = safe_eval(image_data)
    if isinstance(image_dict, dict):
        return image_dict.get('imageUrl', '')
    
    # If it's a string that looks like a URL
    if isinstance(image_data, str) and ('http' in image_data or '.jpg' in image_data or '.png' in image_data):
        # Extract URL from string
        match = re.search(r'https?://[^\s\'"}\]]+', image_data)
        if match:
            return match.group()
    
    return ''

def extract_all_image_urls(image_data, additional_images_data):
    """
    Extract all image URLs from both image and additionalImages columns.
    
    Args:
        image_data: The main image data (string or dict)
        additional_images_data: The additional images data (string or list)
        
    Returns:
        list: List of all image URLs
    """
    image_urls = []
    
    # Extract main image URL
    main_image_url = extract_image_url(image_data)
    if main_image_url:
        image_urls.append(main_image_url)
    
    # Extract additional image URLs
    if not pd.isna(additional_images_data) and additional_images_data != '':
        # Try to parse as list
        additional_images_list = safe_eval(additional_images_data)
        if isinstance(additional_images_list, list):
            for img in additional_images_list:
                if isinstance(img, dict) and 'imageUrl' in img:
                    url = img['imageUrl']
                    if url and url not in image_urls:  # Avoid duplicates
                        image_urls.append(url)
    
    logger.debug(f"Extracted {len(image_urls)} image URLs")
    return image_urls

def extract_seller_username(seller_data):
    """Extract username from seller data."""
    if pd.isna(seller_data) or seller_data == '':
        return ''
    
    # Try to parse as dict
    seller_dict = safe_eval(seller_data)
    if isinstance(seller_dict, dict):
        return seller_dict.get('username', '')
    
    # Try to extract username from string
    if isinstance(seller_data, str):
        match = re.search(r"'username':\s*'([^']+)'", seller_data)
        if match:
            return match.group(1)
    
    return ''

def extract_category_value(categories_data):
    """Extract the second category name from categories data."""
    if pd.isna(categories_data) or categories_data == '':
        return ''
    
    # Try to parse as list
    categories_list = safe_eval(categories_data)
    if isinstance(categories_list, list) and len(categories_list) > 1:
        second_cat = categories_list[1]
        if isinstance(second_cat, dict):
            return second_cat.get('categoryName', '')
    
    return ''

def extract_multiple_values(data, key):
    """Extract multiple values from a list of dictionaries."""
    if pd.isna(data) or data == '':
        return []
    
    # Try to parse as list
    data_list = safe_eval(data)
    if isinstance(data_list, list):
        values = []
        for item in data_list:
            if isinstance(item, dict) and key in item:
                values.append(item[key])
        return values
    
    return []

def get_first_localized_aspect(aspects_data):
    """
    Extract the first item from localizedAspects list.
    
    Args:
        aspects_data: The localizedAspects data (string or list)
        
    Returns:
        tuple: (name, value) from the first aspect, or ('', '') if not found
        
    Example:
        aspects = [{'type': 'STRING', 'name': 'Item', 'value': '(Battle Scarab) Scarab Claw Assembly'}]
        get_first_localized_aspect(aspects) -> ('Item', '(Battle Scarab) Scarab Claw Assembly')
    """
    if pd.isna(aspects_data) or aspects_data == '':
        return ('', '')
    
    # Try to parse as list
    aspects_list = safe_eval(aspects_data)
    if isinstance(aspects_list, list) and len(aspects_list) > 0:
        first_aspect = aspects_list[0]
        if isinstance(first_aspect, dict):
            name = first_aspect.get('name', '')
            value = first_aspect.get('value', '')
            return (name, value)
    
    return ('', '')

def extract_from_localized_aspects(aspects_data, aspect_name, default=''):
    """Extract value from localizedAspects where name matches aspect_name."""
    if pd.isna(aspects_data) or aspects_data == '':
        return default
    
    # Try to parse as list
    aspects_list = safe_eval(aspects_data)
    if isinstance(aspects_list, list):
        for aspect in aspects_list:
            if isinstance(aspect, dict) and aspect.get('name') == aspect_name:
                return aspect.get('value', default)
    
    return ''

def get_val(row, *columns, default=''):
    """Get value from row, trying multiple columns in order."""
    for col in columns:
        if col in row and pd.notna(row[col]) and row[col] != '':
            return row[col]
    return default

def normalize_handle(text, item_id=None):
    """
    Normalize text to Shopify handle format and append first 5 digits of item_id.
    Extracts digits from the portion after the first '|' in the item_id if present.
    
    Args:
        text (str): The text to normalize
        item_id (str, optional): The item ID to extract digits from
        
    Returns:
        str: Normalized handle string limited to 50 characters
        
    Example:
        normalize_handle("Vintage Daishin Musical Jolly Chimp", "v1|256998525193|0")
        -> "vintage-daishin-musical-jolly-chimp-25699"
    """
    if not isinstance(text, str):
        text = str(text) if text is not None else ''
    
    text = text.lower()
    text = re.sub(r'[^a-z0-9]+', '-', text)
    text = re.sub(r'-+', '-', text)
    text = text.strip('-')
    
    id_suffix = ''
    if item_id:
        item_id_str = str(item_id)
        parts = item_id_str.split('|')
        if len(parts) > 1 and parts[1]:
            digits = ''.join(re.findall(r'\d', parts[1]))
        else:
            digits = ''.join(re.findall(r'\d', item_id_str))
        id_suffix = f"-{digits[:5]}" if digits else ''
    
    # Limit to 50 characters total
    result = text + id_suffix
    return result

def extract_variant_sku(item_id):
    """
    Extract variant SKU from itemId.
    The itemId format is: v1|{item_id}|{variation_id}
    Returns the variation_id part.
    
    Args:
        item_id (str): The item ID in format v1|176368685343|475886041881
        
    Returns:
        str: The variation_id (third part) or empty string if not found
        
    Example:
        extract_variant_sku("v1|176368685343|475886041881") -> "475886041881"
    """
    if not item_id or pd.isna(item_id):
        return ''
    
    item_id_str = str(item_id)
    parts = item_id_str.split('|')
    
    # Check if we have the expected format with 3 parts
    if len(parts) >= 3 and parts[2]:
        return parts[2]
    
    return ''

def has_valid_variation(item_id):
    """
    Check if itemId has a valid variation (not 0).
    
    Args:
        item_id (str): The item ID in format v1|176368685343|475886041881
        
    Returns:
        bool: True if variation_id exists and is not "0", False otherwise
        
    Example:
        has_valid_variation("v1|176368685343|475886041881") -> True
        has_valid_variation("v1|176368685343|0") -> False
    """
    if not item_id or pd.isna(item_id):
        return False
    
    item_id_str = str(item_id)
    parts = item_id_str.split('|')
    
    # Check if we have the expected format with 3 parts and variation_id is not "0"
    if len(parts) >= 3 and parts[2] and parts[2] != '0':
        return True
    
    return False

def extract_weight(text):
    """Extract weight values from text and convert to grams (e.g., '66lbs' -> 29937.1)"""
    if not isinstance(text, str):
        return 0
        
    # Conversion factors to grams
    conversions = {
        'lb': 453.592,    # 1 lb = 453.592 grams
        'lbs': 453.592,   # 1 lb = 453.592 grams
        'pounds': 453.592, # 1 pound = 453.592 grams
        'pound': 453.592,  # 1 pound = 453.592 grams
        'kg': 1000,       # 1 kg = 1000 grams
        'g': 1,           # 1 g = 1 gram
        'gram': 1,        # 1 gram = 1 gram
        'grams': 1        # 1 gram = 1 gram
    }
    
    # Look for weight patterns
    weight_patterns = [
        r'(\d+\.?\d*)\s*(lbs?|pounds?|kg|grams?|g)\b',  # matches various weight units
    ]
    
    # Try each pattern
    for pattern in weight_patterns:
        match = re.search(pattern, text.lower())
        if match:
            try:
                value = float(match.group(1))
                unit = match.group(2)
                
                # Find conversion factor
                for unit_key, factor in conversions.items():
                    if unit == unit_key:
                        weight_grams = value * factor
                        logger.debug(f"Extracted weight: {value}{unit} = {weight_grams}g")
                        return weight_grams  # Return weight in grams
                        
            except:
                continue
                
    return 0  # Default if no weight found


def transform_data(df_merged):
    """Transform merged dataframe to Shopify format."""
    logger.info(f"Starting transformation of {len(df_merged)} rows")
    rows = []
    
    # Track statistics
    stats = {
        'total_rows': len(df_merged),
        'rows_with_variations': 0,
        'rows_with_images': 0,
        'rows_with_weight': 0,
        'rows_with_price': 0,
        'errors': 0
    }
    
    for idx, row in df_merged.iterrows():
        try:
            if idx % 100 == 0:
                logger.info(f"Processing row {idx}/{len(df_merged)}")
                
            shopify_row = shopify_schema.copy()

            # --- Mapping based on shopify_schema.json ---
            item_id = get_val(row, 'itemId', default='')
            title = get_val(row, 'title', default='')
            
            handle = normalize_handle(title, item_id)
            shopify_row['Handle'] = handle
            shopify_row['Title'] = title
            
            logger.debug(f"Processing item {item_id}: {title[:50]}...")
            
            # Get description
            description = get_val(row, 'description', 'shortDescription', 'itemDescription', 'longDescription', default='')
            shopify_row['Body (HTML)'] = description
            
            # Extract just the username from seller data
            seller_data = get_val(row, 'seller', 'seller_detail', default='')
            shopify_row['Vendor'] = extract_seller_username(seller_data) or 'Battery Operated'
            
            # Extract the second category name
            categories_data = get_val(row, 'categories', default='')
            category_value = extract_category_value(categories_data)
            shopify_row['Product Category'] = category_value
            shopify_row['Type'] = category_value
            
            # Extract tags from multiple sources
            tags = []
            # From categories
            if categories_data:
                category_names = extract_multiple_values(categories_data, 'categoryName')
                tags.extend(category_names)
            # From other potential tag fields
            tags_field = get_val(row, 'tags', default='')
            if tags_field:
                if isinstance(tags_field, str):
                    tags.extend([t.strip() for t in tags_field.split(',') if t.strip()])
            shopify_row['Tags'] = ', '.join(set(tags))  # Remove duplicates
            
            shopify_row['Published'] = True
            
            # Check if itemId has a valid variation
            if has_valid_variation(item_id):
                stats['rows_with_variations'] += 1
                # Extract Option1 Name and Value from localizedAspects
                localized_aspects = get_val(row, 'localizedAspects', default='')
                
                # Get the name and value from the first localized aspect
                option1_name, option1_value = get_first_localized_aspect(localized_aspects)
                
                # Set Option1 Name and Value
                shopify_row['Option1 Name'] = option1_name if option1_name else ''
                shopify_row['Option1 Value'] = option1_value if option1_value else ''
            else:
                # No variation or variation is 0, set Option1 fields to empty
                shopify_row['Option1 Name'] = ''
                shopify_row['Option1 Value'] = ''
            
            shopify_row['Option2 Name'] = get_val(row, 'option2_name', default='')
            shopify_row['Option2 Value'] = get_val(row, 'option2_value', default='')
            shopify_row['Option3 Name'] = get_val(row, 'option3_name', default='')
            shopify_row['Option3 Value'] = get_val(row, 'option3_value', default='')
            
            # Extract variant SKU from itemId
            shopify_row['Ebay Variant SKU'] = extract_variant_sku(item_id)
            
            # Extract weight
            weight_in_grams = 0
            for field in ['description', 'shortDescription', 'title', 'conditionDescription']:
                text_to_search = get_val(row, field, default='')
                extracted_weight = extract_weight(text_to_search)
                if extracted_weight > 0:
                    weight_in_grams = extracted_weight
                    stats['rows_with_weight'] += 1
                    break
            shopify_row['Variant Grams'] = weight_in_grams  # Weight in grams
            shopify_row['Variant Inventory Tracker'] = 'shopify'
            
            # Get inventory quantity from estimatedAvailabilities
            qty = 0
            avail_data = get_val(row, 'estimatedAvailabilities', default='')
            if avail_data:
                avail_list = safe_eval(avail_data)
                if isinstance(avail_list, list) and len(avail_list) > 0:
                    qty = avail_list[0].get('estimatedAvailableQuantity', 0) if isinstance(avail_list[0], dict) else 0
            shopify_row['Variant Inventory Qty'] = int(qty)
            
            shopify_row['Variant Inventory Policy'] = 'deny'
            shopify_row['Variant Fulfillment Service'] = 'manual'
            
            # Extract price value correctly
            price_data = get_val(row, 'price', 'price_detail', default='')
            price_value = extract_price_value(price_data)
            shopify_row['Variant Price'] = price_value
            if price_value > 0:
                stats['rows_with_price'] += 1
            
            # Get marketing price if available
            marketing_price_data = get_val(row, 'marketingPrice', 'marketingPrice_detail', default='')
            compare_price = extract_price_value(marketing_price_data)
            shopify_row['Variant Compare At Price'] = compare_price if compare_price > price_value else 0.0
            
            shopify_row['Variant Requires Shipping'] = True
            shopify_row['Variant Taxable'] = True
            shopify_row['Variant Barcode'] = ''

            # Extract all image URLs from both image and additionalImages columns
            image_data = get_val(row, 'image', 'image_detail', default='')
            additional_images_data = get_val(row, 'additionalImages', 'additionalImages_detail', default='')
            
            # Get all image URLs as a list
            all_image_urls = extract_all_image_urls(image_data, additional_images_data)
            
            # Store images as a comma-separated string instead of a list
            if all_image_urls:
                # Join all image URLs into a single comma-separated string
                shopify_row['Image Src'] = ', '.join(all_image_urls)
                stats['rows_with_images'] += 1
                shopify_row['Image Position'] = '1'
                shopify_row['Image Alt Text'] = shopify_row['Title']
                # Use first image for Variant Image
                shopify_row['Variant Image'] = all_image_urls[0]
            else:
                shopify_row['Image Src'] = ''
                shopify_row['Image Position'] = ''
                shopify_row['Image Alt Text'] = ''
                shopify_row['Variant Image'] = ''
            
            shopify_row['Gift Card'] = False
            shopify_row['SEO Title'] = shopify_row['Title'][:70]  # Limit to 70 chars
            
            # Get shortDescription for SEO Description
            short_description = get_val(row, 'shortDescription', default='')
            shopify_row['SEO Description'] = short_description if short_description else '' 
            
            shopify_row['Google Shopping / Google Product Category'] = category_value
            shopify_row['Google Shopping / Gender'] = get_val(row, 'gender', default='')
            shopify_row['Google Shopping / Age Group'] = get_val(row, 'ageGroup', default='')
            shopify_row['Google Shopping / MPN'] = get_val(row, 'mpn', default='')
            
            # Get condition
            condition = get_val(row, 'condition', 'condition_detail', default='New')
            if condition and isinstance(condition, str) and condition.lower() in ['new', 'used', 'refurbished']:
                shopify_row['Google Shopping / Condition'] = condition.capitalize()
            else:
                shopify_row['Google Shopping / Condition'] = 'New'
            
            shopify_row['Google Shopping / Custom Product'] = ''
            shopify_row['Google Shopping / Custom Label 0'] = get_val(row, 'brand', default='')
            shopify_row['Google Shopping / Custom Label 1'] = get_val(row, 'material', default='')
            shopify_row['Google Shopping / Custom Label 2'] = get_val(row, 'size', default='')
            shopify_row['Google Shopping / Custom Label 3'] = get_val(row, 'color', default='')
            shopify_row['Google Shopping / Custom Label 4'] = ''
            
            shopify_row['Collection URL (product.metafields.custom.collection_url)'] = get_val(row, 'itemWebUrl', 'itemWebUrl_detail', default='')
            shopify_row['enable_best_price (product.metafields.custom.enable_best_price)'] = True
            shopify_row['Google: Custom Product (product.metafields.mm-google-shopping.custom_product)'] = ''
            
            # Get rating count

            shopify_row['Product rating count (product.metafields.reviews.rating_count)'] = ''
            
            shopify_row['Variant Weight Unit'] = 'g'  # Always use grams
            shopify_row['Variant Tax Code'] = ''
            shopify_row['Cost per item'] = round(price_value * 0.7, 2) if price_value else 0.0  # Example: 70% of price as cost
            shopify_row['Included / United States'] = True
            shopify_row['Price / United States'] = ''
            shopify_row['Compare At Price / United States'] = ''
            shopify_row['Included / International'] = False
            shopify_row['Price / International'] = ''
            shopify_row['Compare At Price / International'] = ''
            shopify_row['Status'] = 'active'
            shopify_row['Video Src'] = ''
            shopify_row['Video Name'] = ''
            shopify_row['Variants'] = ''
            shopify_row['Battery Option Value'] = ''
            shopify_row['Battery Price'] = ''
            shopify_row['itemId Ebay'] = item_id
            shopify_row['CreatedDate'] = pd.Timestamp.now().strftime('%Y-%m-%d %H:%M:%S')

            rows.append(shopify_row)
            
        except Exception as e:
            logger.error(f"Error processing row {idx}: {str(e)}")
            stats['errors'] += 1
            continue
    
    # Create dataframe from rows
    shopify_columns = list(shopify_schema.keys())
    df_shopify = pd.DataFrame(rows, columns=shopify_columns)
    
    # Log statistics
    logger.info("Transformation complete. Statistics:")
    logger.info(f"  - Total rows processed: {stats['total_rows']}")
    logger.info(f"  - Rows with variations: {stats['rows_with_variations']}")
    logger.info(f"  - Rows with images: {stats['rows_with_images']}")
    logger.info(f"  - Rows with weight: {stats['rows_with_weight']}")
    logger.info(f"  - Rows with price: {stats['rows_with_price']}")
    logger.info(f"  - Errors encountered: {stats['errors']}")
    logger.info(f"  - Successfully transformed: {len(df_shopify)} rows")
    
    return df_shopify

def main():
    """Main function to run the eBay to Shopify data transformation."""
    import gc
    load_dotenv()
    ACCOUNT_NAME = os.getenv('ACCOUNT_NAME')
    CONTAINER_NAME = os.getenv('CONTAINER_NAME')
    ACCOUNT_KEY = os.getenv('ACCOUNT_KEY')
    basepath = f"abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/"

    logger.info("Starting eBay to Shopify data transformation script")
    logger.info(f"Azure Storage Account: {ACCOUNT_NAME}")
    logger.info(f"Container: {CONTAINER_NAME}")
    logger.info("Loading data from Delta tables...")

    # Load existing processed items first to filter new ones early
    try:
        df_raw_details = azs.read_delta_table(f"{basepath}Detail Format Shopify/Raw Detail Format Shopify", columns=['itemId Ebay'])
        if df_raw_details is not None:
            processed_ids = set(df_raw_details['itemId Ebay'].unique())
            logger.info(f"Loaded {len(processed_ids)} already processed item IDs")
        else:
            processed_ids = set()
            logger.warning("Raw Detail Format Shopify table is empty or could not be read")
    except Exception as e:
        logger.warning(f"Could not load existing Raw Detail Format Shopify data (may not exist yet): {str(e)}")
        processed_ids = set()

    # Load Item Detail (where most data resides)
    detail_cols = [
        'itemId', 'title', 'description', 'shortDescription', 'seller', 
        'price', 'marketingPrice', 'image', 'additionalImages', 'localizedAspects', 
        'conditionDescription', 'estimatedAvailabilities', 'condition', 'gender', 
        'ageGroup', 'mpn', 'brand', 'material', 'size', 'color', 'itemWebUrl'
    ]
    try:
        df_details = azs.read_delta_table(f"{basepath}Raw Detail/Item Detail", columns=detail_cols)
        if df_details is None or df_details.empty:
            logger.info("No Item Detail data found, exiting.")
            return
        
        # Filter for ONLY new items immediately
        df_details = df_details[~df_details['itemId'].isin(processed_ids)].copy()
        new_count = len(df_details)
        logger.info(f"Filtered to {new_count} new items to process")
        
        if new_count == 0:
            logger.info("No new data to process, exiting script.")
            return
            
    except Exception as e:
        logger.error(f"Failed to load Item Detail table: {str(e)}")
        raise

    # Load ONLY necessary columns from Search Summary for the new items
    try:
        # We only need 'categories' from summary as everything else is in details
        summary_cols = ['itemId', 'categories']
        df_products = azs.read_delta_table(f"{basepath}Raw Detail/Search Summary", columns=summary_cols)
        
        if df_products is not None:
            # Filter summary to only new items too
            df_products = df_products[df_products['itemId'].isin(df_details['itemId'])].copy()
            logger.info(f"Loaded category data for {len(df_products)} new items")
        else:
            logger.warning("Search Summary table could not be read")
            df_products = pd.DataFrame(columns=['itemId', 'categories'])
    except Exception as e:
        logger.error(f"Failed to load Search Summary table: {str(e)}")
        raise

    # Merge product and detail data on 'itemId'
    logger.info("Merging category data into detail records")
    df_merged = pd.merge(df_details, df_products, on='itemId', how='left')
    logger.info(f"Merge complete. Result has {len(df_merged)} rows")
    
    # Cleanup source dataframes to save memory
    del df_details
    del df_products
    gc.collect()

    logger.info("Starting data transformation...")
    df_merged = df_merged.drop_duplicates(subset=['itemId'])
    final = transform_data(df_merged)
    
    # Optimization: Drop index to prevent __index_level_0__ schema conflicts
    final = final.reset_index(drop=True)
    
    del df_merged
    gc.collect()

    logger.info(f"Upserting {len(final)} new records to Delta table...")
    try:
        azs.upsert_delta_table(final, f"{basepath}Detail Format Shopify/Raw Detail Format Shopify", mode='append', convert_to_str=False)
        logger.info("Data upsert completed successfully")
    except Exception as e:
        logger.error(f"Failed to upsert data: {str(e)}")
        raise
    logger.info("Script completed successfully")

if __name__ == "__main__":
    main()
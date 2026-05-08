import logging
import os 
import pandas as pd
from typing import Optional, Tuple
from dotenv import load_dotenv
from utils import azure_storage_utility as azs
import os
from openai import AsyncAzureOpenAI
import asyncio

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)
load_dotenv()

async def agenerate_description(row, system_message="You are an AI assistant that helps people find information."):
    """
    Call Azure OpenAI API asynchronously to generate product descriptions.
    
    Args:
        row: DataFrame row containing 'Body (HTML)' and 'Title' columns
        system_message (str): The system message to set AI behavior (optional)
    
    Returns:
        str: The AI's response text with product description
        
    Usage Examples:

    In Regular Python Script:
        import asyncio
        
        # Single row
        result = asyncio.run(agenerate_description(row))
        
        # Multiple rows
        async def process_all(df):
            tasks = [agenerate_description(row) for _, row in df.iterrows()]
            return await asyncio.gather(*tasks)
        
        results = asyncio.run(process_all(df))
        df['Generated_Description'] = results
    """
    subscription_key = os.getenv("AZURE_OPENAI_API_KEY")
    endpoint = os.getenv("ENDPOINT_URL")
    deployment = os.getenv("DEPLOYMENT_NAME")
    
    row_body = row['Body (HTML)'].replace('', '-a-')
    row_title = row['Title'].replace('-', '-a-')
    
    # Initialize Azure OpenAI async client
    client = AsyncAzureOpenAI(
        azure_endpoint=endpoint,
        api_key=subscription_key,
        api_version="2025-01-01-preview",
    )
    
    system_message = f'''
Your mission is to transform a basic product Title and a Input Given (scraped from a marketplace) into a highly-engaging, unique, and new product description that is optimized for search engines and drives conversions.If Input Given is 'Empty' or Blank, you must generate a new description based on the Title only!.
You Must RESPOND ONLY WITH THE NEW PRODUCT DESCRIPTION IN PURE HTML AND NO CSS.
Your primary objectives are:
Analyze and Extract: First, thoroughly analyze the provided Title and Previous Description to identify all key features, product specifications (like voltage, speed, dimensions, weight capacity), and any product variants (e.g., different colors).
Create Compelling, Unique Descriptions: Based on the extracted information, write a completely new, one-of-a-kind, adventurous, and playful description. Use vivid language, synonyms, and varied sentence structures to make the new description stand out, AND MUST BE IN MINIMUM IN 500 WORDS.
Target Ideal Customers: Write directly to the customer, using "you" and language that resonates with parents and gift-givers looking for exciting toys for children.
Highlight Benefits, Not Just Features: For every feature you describe, explain the benefit to the child or parent. Focus on how the ride-on toy creates a fun, imaginative, and exciting experience.
Seamlessly Integrate Keywords: Naturally weave in the phrase 'ride-on' and other relevant keywords throughout the description. The product title, {row_title}, you must replace '-a-' from title with ' ' and must be used in the opening paragraph, preceded only by "The".
Maintain Brand Voice: Keep the tone adventurous and playful, while ensuring the terms "car" and "truck" are used specifically and not replaced with synonyms.
Strict Guidelines to Follow:
Individual Variant Descriptions: If you identify different product variants (e.g., "Red" and "Black"), describe each one separately, creating clear boundaries between them. This is crucial for avoiding duplicate content and providing a better user experience.
Clean Up the Content: Your new description must be free of any information regarding payment, returns, feedback, company background, warranties, shipping, or contact details, even if this information is present in the Previous Description.
No Marketplace Mentions: You must remove any references to e-commerce platforms such as eBay, Amazon, etc., that might be in the source text.
Omit Health Warnings: Exclude any information about health-related warnings (e.g., cancer, reproductive harm).
Use Imperial Measurements: All measurements must be in imperial units (e.g., inches, pounds). If the source text provides metric units, you must convert them. Do not include conversion notes in the description.
Formatting Requirements:
No CSS Style HTML: The final output MUST be in a clean, no CSS Style HTML format (e.g., using <p>, <h3>, <ul>, <li>).
Well-Structured Content: Use a combination of well-written paragraphs for storytelling and bullet points to list the key features and specifications you extracted. This improves readability and user experience.
Your ultimate goal is to produce a polished, SEO-friendly, and highly engaging product description that captures the imagination of the customer and drives them to make a purchase, using only the raw information from the title and a scraped description.
    '''
    
    chat_prompt = [
        {
            "role": "system",
            "content": [
                {
                    "type": "text",
                    "text": system_message
                }
            ]
        },
        {
            "role": "user",
            "content": [
                {
                    "type": "text",
                    "text": row_body
                }
            ]
        }
    ]
    
    completion = await client.chat.completions.create(
        model=deployment,
        messages=chat_prompt,
        max_tokens=2000,
        temperature=0.8,
        top_p=0.95,
        frequency_penalty=0,
        presence_penalty=0,
        stop=None,
        stream=False
    )
    
    desc = completion.choices[0].message.content
    return desc


async def process_descriptions_async(df: pd.DataFrame,
                                   output_column: str = 'Body (HTML)',
                                   status_column: str = 'genDescription_Status',
                                   batch_size: Optional[int] = None,
                                   delay: float = 0,
                                   output_file: Optional[str] = None,
                                   update_key: str = 'Handle') -> pd.DataFrame:
    """
    Process descriptions asynchronously for an entire DataFrame with error handling.
    
    Args:
        df: Input DataFrame (must contain 'Body (HTML)' and 'Title' columns)
        output_column: Name of the column to store generated descriptions
        status_column: Name of the column to store generation status
        batch_size: Process in batches to avoid rate limits (None = all at once)
        delay: Delay between batches in seconds
        output_file: Path to save incremental results (optional)
        update_key: Column to use as unique identifier for updates (default: 'Handle')
        
    Returns:
        DataFrame with generated descriptions and status columns
    """
    df_result = df.copy()
    df_result = df_result.fillna('Empty')
    
    if update_key not in df_result.columns:
        raise ValueError(f"Update key column '{update_key}' not found in DataFrame")
    
    if status_column not in df_result.columns:
        df_result[status_column] = 'Pending'
        print(f"Initialized '{status_column}' column with 'Pending' status")
    
    already_successful_in_input = set()
    failed_in_input = set()
    already_successful_in_input = set(df_result[df_result[status_column] == 'Success'][update_key].values)
    failed_in_input = set(df_result[df_result[status_column] == 'Failed'][update_key].values)
    if len(already_successful_in_input) > 0:
        print(f"Found {len(already_successful_in_input)} already successfully processed rows in input dataframe")
    if len(failed_in_input) > 0:
        print(f"Found {len(failed_in_input)} failed rows to retry in input dataframe")
    
    existing_df = None
    if output_file and os.path.exists(output_file):
        try:
            existing_df = pd.read_csv(output_file)
            if update_key in existing_df.columns:
                # Initialize status column in existing_df if it doesn't exist
                if status_column not in existing_df.columns:
                    existing_df[status_column] = 'Pending'
                    print(f"Added '{status_column}' column to existing file")
                
                # Create a set of handles that have already been successfully processed
                processed_handles = set(existing_df[existing_df[status_column] == 'Success'][update_key].values)
                failed_handles = set(existing_df[existing_df[status_column] == 'Failed'][update_key].values)
                print(f"Found {len(processed_handles)} already successfully processed rows in output file")
                print(f"Found {len(failed_handles)} failed rows to retry in output file")
            else:
                existing_df = None
                print(f"Warning: Update key '{update_key}' not found in existing file")
        except Exception as e:
            print(f"Warning: Could not read existing file: {e}")
            existing_df = None
    
    async def safe_generate_description(row, index) -> Tuple[int, str, str, str]:
        """
        Safely generate description with error handling.
        Returns: (index, generated_description, status, handle)
        """
        try:
            result = await agenerate_description(row)
            return (index, result, 'Success', row[update_key])
        except Exception as e:
            print(f"Error generating description for {update_key}: {row[update_key]} - {str(e)}")
            return (index, row['Body (HTML)'], 'Failed', row[update_key])
    
    handles_to_process = set(df_result[update_key].values)
    handles_to_process = handles_to_process - already_successful_in_input
    
    if existing_df is not None and status_column in existing_df.columns:
        successful_handles = set(existing_df[existing_df[status_column] == 'Success'][update_key].values)
        handles_to_process = handles_to_process - successful_handles
    if len(handles_to_process) == 0:
        print("All rows have already been successfully processed!")
        return df_result
    
    if batch_size:
        all_results = []
        rows_to_process = df_result[df_result[update_key].isin(handles_to_process)]
        
        for i in range(0, len(rows_to_process), batch_size):
            batch = rows_to_process.iloc[i:i+batch_size]
            
            tasks = [safe_generate_description(row, idx) for idx, row in batch.iterrows()]
            batch_results = await asyncio.gather(*tasks)
            all_results.extend(batch_results)
            
            for idx, desc, status, handle in batch_results:
                mask = df_result[update_key] == handle
                df_result.loc[mask, output_column] = desc
                df_result.loc[mask, status_column] = status
            
            if output_file:
                if existing_df is not None:
                    for idx, desc, status, handle in batch_results:
                        mask = existing_df[update_key] == handle
                        if mask.any():
                            existing_df.loc[mask, output_column] = desc
                            existing_df.loc[mask, status_column] = status
                        else:
                            new_row = df_result[df_result[update_key] == handle].iloc[0].to_dict()
                            existing_df = pd.concat([existing_df, pd.DataFrame([new_row])], ignore_index=True)
                    
                    existing_df.to_csv(output_file, index=False)
                else:
                    df_result.to_csv(output_file, index=False)
                    existing_df = df_result.copy()
                
                print(f"Saved/updated batch {i//batch_size + 1} to {output_file}")
            
            print(f"Processed batch {i//batch_size + 1}/{(len(rows_to_process) + batch_size - 1)//batch_size}")
            
            if delay > 0 and i + batch_size < len(rows_to_process):
                await asyncio.sleep(delay)
    else:
        rows_to_process = df_result[df_result[update_key].isin(handles_to_process)]
        tasks = [safe_generate_description(row, idx) for idx, row in rows_to_process.iterrows()]
        all_results = await asyncio.gather(*tasks)
        
        for idx, desc, status, handle in all_results:
            mask = df_result[update_key] == handle
            df_result.loc[mask, output_column] = desc
            df_result.loc[mask, status_column] = status
        
        if output_file:
            if existing_df is not None:
                for handle in handles_to_process:
                    mask_new = df_result[update_key] == handle
                    mask_existing = existing_df[update_key] == handle
                    
                    if mask_existing.any():
                        existing_df.loc[mask_existing, output_column] = df_result.loc[mask_new, output_column].iloc[0]
                        existing_df.loc[mask_existing, status_column] = df_result.loc[mask_new, status_column].iloc[0]
                    else:
                        existing_df = pd.concat([existing_df, df_result[mask_new]], ignore_index=True)
                
                existing_df.to_csv(output_file, index=False)
            else:
                df_result.to_csv(output_file, index=False)
    
    if len(handles_to_process) > 0:
        success_count = len([r for r in all_results if r[2] == 'Success'])
        failed_count = len([r for r in all_results if r[2] == 'Failed'])
        print(f"\nDescription generation complete: {success_count} successful, {failed_count} failed")
    
    if existing_df is not None:
        if status_column not in existing_df.columns:
            existing_df[status_column] = 'Pending'
        return existing_df
    else:
        return df_result

async def process_dataframe_descriptions(input_df: pd.DataFrame,
                                        output_column: str = 'Body (HTML)',
                                        status_column: str = 'genDesc_Status',
                                        batch_size: int = 25,
                                        delay: float = 4,
                                        update_key: str = 'Handle',
                                        retry_failed: bool = True) -> pd.DataFrame:
    """
    Process descriptions for a dataframe without file I/O.
    
    Args:
        input_df: Input DataFrame (must contain 'Body (HTML)' and 'Title' columns)
        output_column: Name of the column to store generated descriptions
        status_column: Name of the column to store generation status
        batch_size: Process in batches to avoid rate limits
        delay: Delay between batches in seconds
        update_key: Column to use as unique identifier (default: 'Handle')
        retry_failed: Whether to retry failed rows (default: True)
        
    Returns:
        DataFrame with generated descriptions and status columns
        
    Example:
        # Load your dataframe
        df = pd.read_csv('your_data.csv')
        
        # Process descriptions
        result_df = await process_dataframe_descriptions(df)
        
        # Or in a non-async context:
        result_df = asyncio.run(process_dataframe_descriptions(df))
    """
    result_df = await process_descriptions_async(
        input_df,
        output_column=output_column,
        status_column=status_column,
        batch_size=batch_size,
        delay=delay,
        output_file=None,  # No file operations
        update_key=update_key
    )
    
    return result_df



async def process_generate_desc_delta(
                                  input_path: str,
                                #   output_path: str,
                                  output_column: str = 'Body (HTML)',
                                  status_column: str = 'genDesc_Status',
                                  batch_size: int = 25,
                                  delay: float = 4,
                                  update_key: str = 'Handle',
                                  chunk_size: int = 500) -> pd.DataFrame:
    """
    Read data from Delta table, process descriptions using Azure OpenAI, and write back to Delta table.
    
    Args:
        input_path: Path to the input Delta table
        output_column: Name of the column to store generated descriptions (default: 'Body (HTML)')
        status_column: Name of the column to store generation status (default: 'genDesc_Status')
        batch_size: Process in batches to avoid rate limits (default: 25)
        delay: Delay between batches in seconds (default: 4)
        update_key: Column to use as unique identifier (default: 'Handle')
        chunk_size: Process and save in chunks of this size (default: 500)
        
    Returns:
        DataFrame with generated descriptions and status columns
    """
    try:
        input_df = azs.read_delta_table(input_path)
        
        input_df = input_df.dropna(how='all')
        logging.info(f"Read {len(input_df)} rows from storage")
        
        if status_column in input_df.columns:
            rows_to_process = input_df[input_df[status_column] != 'Success'].copy()
            already_successful = input_df[input_df[status_column] == 'Success'].copy()
            logging.info(f"Found {len(already_successful)} already successful rows, will process {len(rows_to_process)} rows")
            
            if len(rows_to_process) == 0:
                logging.info("All rows already successfully processed!")
                return input_df
        else:
            rows_to_process = input_df.copy()
            already_successful = pd.DataFrame()
            logging.info(f"Status column '{status_column}' not found, will process all {len(rows_to_process)} rows")
        
        if len(rows_to_process) > 0:
            # Process in chunks of chunk_size
            total_chunks = (len(rows_to_process) + chunk_size - 1) // chunk_size
            total_processed = 0
            
            logging.info(f"Processing {len(rows_to_process)} records in {total_chunks} chunks of {chunk_size}")
            
            for chunk_num, i in enumerate(range(0, len(rows_to_process), chunk_size), 1):
                chunk_start_time = asyncio.get_event_loop().time()
                chunk = rows_to_process.iloc[i:i+chunk_size]
                
                logging.info(f"Processing chunk {chunk_num}/{total_chunks} ({len(chunk)} records)")
                
                # Process descriptions for this chunk
                processed_chunk = await process_dataframe_descriptions(
                    chunk,
                    output_column=output_column,
                    status_column=status_column,
                    batch_size=batch_size,
                    delay=delay,
                    update_key=update_key
                )
                
                # Upload this chunk to Delta Table
                logging.info(f"Uploading chunk {chunk_num} results to Delta Table")
                azs.upsert_delta_table(
                    processed_chunk,
                    input_path,
                    convert_to_str=False,
                    mode='append'
                )
                
                total_processed += len(chunk)
                chunk_elapsed = asyncio.get_event_loop().time() - chunk_start_time
                
                logging.info(f"Chunk {chunk_num} completed in {chunk_elapsed:.2f}s. Total processed: {total_processed}/{len(rows_to_process)}")
                
                # Print chunk summary
                if status_column in processed_chunk.columns:
                    status_counts = processed_chunk[status_column].value_counts()
                    logging.info(f"Chunk {chunk_num} results: {status_counts.to_dict()}")
                
                # Optional: Add a small delay between chunks to avoid overloading
                if chunk_num < total_chunks:
                    await asyncio.sleep(2)
            
            # Return combined results
            if len(already_successful) > 0:
                # Re-read the table to get all results
                result_df = azs.read_delta_table(input_path)
            else:
                result_df = input_df  # This will be updated in the delta table
        else:
            result_df = input_df
        
        logging.info(f"Successfully processed all chunks")
        
        if status_column in result_df.columns:
            status_counts = result_df[status_column].value_counts()
            print("\nOverall Processing Summary:")
            print(status_counts)
        
    except Exception as e:
        logging.error(f"Error in process_generate_desc_delta: {e}")
        raise
    azs.delta_table_cleanup(path=input_path)
    return result_df


async def main_desc_progress():
    load_dotenv()
    """Main function for processing data from and to Delta Table with chunked processing"""
    start_time = asyncio.get_event_loop().time()
    
    ACCOUNT_NAME = os.getenv('ACCOUNT_NAME')
    CONTAINER_NAME = os.getenv('CONTAINER_NAME')
    inputpath = f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/Detail Format Shopify/GenAI'

    logging.info("Starting description generation process")
    
    result_df = await process_generate_desc_delta(
        input_path=inputpath,
        batch_size=25,
        delay=4,
        chunk_size=500  # Process and save every 500 rows
    )
    
    elapsed_time = asyncio.get_event_loop().time() - start_time
    logging.info(f"Description generation process completed in {elapsed_time:.2f}s")
    
    return result_df


import os
import logging
import time
from datetime import datetime
from openai import AzureOpenAI
from dotenv import load_dotenv
from utils import azure_storage_utility as azs
import asyncio
from typing import Optional, Tuple
import pandas as pd

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(funcName)s:%(lineno)d - %(message)s',

)
logger = logging.getLogger(__name__)

def generate_title(row, system_message="You are an AI assistant that helps people find information."):
    """
    Call Azure OpenAI API with a simple prompt and return the AI's response.
    
    Args:
        prompt (str): The user's question or prompt
        system_message (str): The system message to set AI behavior (optional)
    
    Returns:
        str: The AI's response text
    """
    logger.info("Starting title generation for row")
    start_time = time.time()
    
    try:
        load_dotenv()
        subscription_key = os.getenv("AZURE_OPENAI_API_KEY")
        endpoint = os.getenv("ENDPOINT_URL")
        deployment = os.getenv("DEPLOYMENT_NAME")
        
        logger.debug(f"Using endpoint: {endpoint}, deployment: {deployment}")
        
        row_title = row['Title']
        row_title = row_title.replace('\n', ' ').strip()
        row_title = row_title.replace(' ','-*-')
        logger.debug(f"Processing title: {row_title[:50]}...")
        
        # Initialize Azure OpenAI client with key-based authentication
        client = AzureOpenAI(
            azure_endpoint=endpoint,
            api_key=subscription_key,
            api_version="2025-01-01-preview",
        )
        logger.debug("Azure OpenAI client initialized successfully")
        
        row = row['Title']
        system_message = f''' 
        You are an SEO specialist for a toy company. Your task is to Paraphrasing the original title {row} into 1 fresh product title that completely eliminate any reference to shipping, delivery, or similar terms and avoid to use "Ultimate" word.
        return only the title without any additional text or explanation.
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
                        "text": row
                    }
                ]
            }
        ]
        
        logger.info("Sending request to Azure OpenAI API")
        completion = client.chat.completions.create(
            model=deployment,
            messages=chat_prompt,
            max_tokens=200,
            temperature=0.9,
            top_p=0.95,
            frequency_penalty=0,
            presence_penalty=0,
            stop=None,
            stream=False
        )
        
        desc = completion.choices[0].message.content
        elapsed_time = time.time() - start_time
        logger.info(f"Title generated successfully in {elapsed_time:.2f}s")
        logger.debug(f"Generated title: {desc[:50]}...")
        
        return desc
        
    except Exception as e:
        elapsed_time = time.time() - start_time
        logger.error(f"Error generating title after {elapsed_time:.2f}s: {str(e)}")
        raise

async def agenerate_title(row, system_message="You are an AI assistant that helps people find information."):
    """
    Call Azure OpenAI API with a simple prompt and return the AI's response (async version).
    
    Args:
        row: The row data containing title and body information
        system_message (str): The system message to set AI behavior (optional)
    
    Returns:
        str: The AI's response text
    
    Usage Examples:
    
    In Jupyter Notebook:
        # Option 1: Direct await (works in Jupyter cells)
        result = await agenerate_title(row)
        
        # Option 2: Using with pandas apply (requires asyncio)
        import asyncio
        async def process_dataframe(df):
            tasks = [agenerate_title(row) for _, row in df.iterrows()]
            results = await asyncio.gather(*tasks)
            return results
        
        # Run in Jupyter cell
        results = await process_dataframe(df_sample)
        df['Generated_Title'] = results
    
    In Regular Python Script:
        import asyncio
        
        # Option 1: Single row
        result = asyncio.run(agenerate_title(row))
        
        # Option 2: Multiple rows with concurrent processing
        async def process_multiple_rows(df):
            tasks = [agenerate_title(row) for _, row in df.iterrows()]
            return await asyncio.gather(*tasks)
        
        results = asyncio.run(process_multiple_rows(df))
        df['Generated_Title'] = results
        
        # Option 3: Sequential processing (safer for rate limits)
        async def process_sequential(df):
            results = []
            for _, row in df.iterrows():
                result = await agenerate_title(row)
                results.append(result)
                # Optional: add delay to respect rate limits
                # await asyncio.sleep(0.1)
            return results
        
        results = asyncio.run(process_sequential(df))
    """
    logger.info("Starting async title generation for row")
    start_time = time.time()
    
    try:
        load_dotenv()
        subscription_key = os.getenv("AZURE_OPENAI_API_KEY")
        endpoint = os.getenv("ENDPOINT_URL")
        deployment = os.getenv("DEPLOYMENT_NAME")
        
        logger.debug(f"Using endpoint: {endpoint}, deployment: {deployment}")
        
        from openai import AsyncAzureOpenAI
        client = AsyncAzureOpenAI(
            api_version="2024-12-01-preview",
            azure_endpoint=endpoint,
            api_key=subscription_key,
        )
        logger.debug("Async Azure OpenAI client initialized successfully")
        
        row_text = row['Title']
        row_text = row_text.replace('\n', ' ').strip()
        row_text = row_text.replace(' ','-*-')
        logger.debug(f"Processing title: {row_text[:50]}...")
        
        system_message = f''' 
        You are an SEO specialist for a toy retail company. Your task is to paraphrase the product title {row_text} into a fresh, concise product title that highlights the product features and benefits.
        
        Guidelines:
        - Create a clear, search-friendly product title
        - Remove any references to shipping, delivery, or logistics
        - Replace -*- with a single space
        - Do not use the word "Ultimate" in the title
        - Keep the title concise and professional
        - Focus on the product features and benefits
        
        Return only the new title text without any additional explanation or formatting.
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
                        "text": row_text
                    }
                ]
            }
        ]
        
        logger.info("Sending async request to Azure OpenAI API")
        completion = await client.chat.completions.create(
            model=deployment,
            messages=chat_prompt,
            max_tokens=200,
            temperature=0.9,
            top_p=0.95,
            frequency_penalty=0,
            presence_penalty=0,
            stop=None,
            stream=False
        )
        
        desc = completion.choices[0].message.content
        elapsed_time = time.time() - start_time
        logger.info(f"Async title generated successfully in {elapsed_time:.2f}s")
        logger.debug(f"Generated title: {desc[:50]}...")
        
        return desc
        
    except Exception as e:
        elapsed_time = time.time() - start_time
        logger.error(f"Error in async title generation after {elapsed_time:.2f}s: {str(e)}")
        raise

# Example usage in Jupyter - fix the incomplete line and demonstrate async usage


async def process_titles_async(df: pd.DataFrame, 
                             column_name: str = 'Title',
                             status_column: str = 'genTitle_Status',
                             batch_size: Optional[int] = None,
                             delay: float = 0) -> pd.DataFrame:
    """
    Process titles asynchronously for an entire DataFrame with error handling.
    
    Args:
        df: Input DataFrame
        column_name: Name of the column to store generated titles
        status_column: Name of the column to store generation status
        batch_size: Process in batches to avoid rate limits (None = all at once)
        delay: Delay between batches in seconds
        
    Returns:
        pd.DataFrame: DataFrame with generated titles and status columns
    """
    logger.info(f"Starting async processing of {len(df)} titles")
    logger.info(f"Batch size: {batch_size}, Delay: {delay}s")
    start_time = time.time()
    
    df_result = df.copy()
    
    async def safe_generate_title(row, index) -> Tuple[int, str, str]:
        """
        Safely generate title with error handling.
        Returns: (index, generated_title, status)
        """
        try:
            logger.debug(f"Processing row {index}: {row['Title'][:30]}...")
            result = await agenerate_title(row)
            logger.debug(f"Row {index} processed successfully")
            return (index, result, 'Success')
        except Exception as e:
            logger.error(f"Error generating title for row {index}: {str(e)}")
            # Return original title on failure
            return (index, row['Title'], 'Failed')
    
    if batch_size:
        logger.info(f"Processing in batches of {batch_size}")
        # Process in batches
        all_results = []
        total_batches = (len(df) + batch_size - 1) // batch_size
        
        for i in range(0, len(df), batch_size):
            batch_start_time = time.time()
            batch_num = i // batch_size + 1
            
            batch = df.iloc[i:i+batch_size]
            batch_indices = list(range(i, min(i+batch_size, len(df))))
            
            logger.info(f"Processing batch {batch_num}/{total_batches} ({len(batch)} items)")
            
            # Create tasks with indices
            tasks = [safe_generate_title(row, idx) for idx, (_, row) in zip(batch_indices, batch.iterrows())]
            batch_results = await asyncio.gather(*tasks)
            all_results.extend(batch_results)
            
            batch_elapsed = time.time() - batch_start_time
            logger.info(f"Batch {batch_num} completed in {batch_elapsed:.2f}s")
            
            # Add delay between batches if specified
            if delay > 0 and i + batch_size < len(df):
                logger.info(f"Waiting {delay}s before next batch...")
                await asyncio.sleep(delay)
    else:
        logger.info("Processing all titles concurrently")
        # Process all at once
        tasks = [safe_generate_title(row, idx) for idx, (_, row) in enumerate(df.iterrows())]
        all_results = await asyncio.gather(*tasks)
    
    # Sort results by index to maintain order
    all_results.sort(key=lambda x: x[0])
    
    # Extract titles and statuses
    generated_titles = [result[1] for result in all_results]
    statuses = [result[2] for result in all_results]
    
    df_result[column_name] = generated_titles
    df_result[status_column] = statuses
    
    # Print summary
    success_count = statuses.count('Success')
    failed_count = statuses.count('Failed')
    total_elapsed = time.time() - start_time
    
    logger.info(f"Title generation complete in {total_elapsed:.2f}s")
    logger.info(f"Results: {success_count} successful, {failed_count} failed")
    logger.info(f"Success rate: {(success_count/len(df)*100):.1f}%")
    
    print(f"\nTitle generation complete: {success_count} successful, {failed_count} failed")
    
    return df_result

async def generate_title():
    """Main async function to process titles"""
    logger.info("Starting main title generation process")
    main_start_time = time.time()
    load_dotenv()
    ACCOUNT_NAME = os.getenv('ACCOUNT_NAME')
    CONTAINER_NAME = os.getenv('CONTAINER_NAME')
    genai_path = f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/Detail Format Shopify/GenAI'
    raw_detail_path = f'abfs://{CONTAINER_NAME}@{ACCOUNT_NAME}.dfs.core.windows.net/Files/Detail Format Shopify/Raw Detail Format Shopify'
    try:
        # Load your DataFrame here
        logger.info("Authenticating with Storage")

        logger.info("Loading raw Shopify data from Storage")
        # Optimization: Only load columns needed for title generation
        df_raw_detail = azs.read_delta_table(raw_detail_path, columns=['Handle', 'Title', 'Body (HTML)'])
        if df_raw_detail is None:
            logger.info("No raw detail data found. Exiting.")
            return
        logger.info(f"Loaded {len(df_raw_detail)} rows from raw data")
        
        df_ai_generated = df_raw_detail[['Handle', 'Title','Body (HTML)']]
        df_ai_generated = df_ai_generated.drop_duplicates(subset=['Handle', 'Title', 'Body (HTML)'], keep='first')
        logger.info(f"After deduplication: {len(df_ai_generated)} unique rows")
        
        logger.info("Loading existing GenAI data for deduplication")
        # Optimization: Only load status and handle for deduplication
        df_genai = azs.read_delta_table(genai_path, columns=['Handle', 'genTitle_Status'])
        if df_genai is None:
            logger.error("No GenAI data found, creating new DataFrame")
            x = df_ai_generated
        else:
            successful_handles = set(df_genai[df_genai['genTitle_Status'] == 'Success']['Handle'].unique())
            logger.info(f"Found {len(successful_handles)} existing successful records")
            x = df_ai_generated[~df_ai_generated['Handle'].isin(successful_handles)].copy()
       
        logger.info(f"New records to process: {len(x)}")
        
        if len(x) == 0:
            logger.info("No new records to process. Exiting.")
            return
        
        # Process titles in chunks of 500
        chunk_size = 500
        total_chunks = (len(x) + chunk_size - 1) // chunk_size
        total_processed = 0
        
        logger.info(f"Processing {len(x)} records in {total_chunks} chunks of {chunk_size}")
        
        for chunk_num, i in enumerate(range(0, len(x), chunk_size), 1):
            chunk_start_time = time.time()
            chunk = x.iloc[i:i+chunk_size]
            
            logger.info(f"Processing chunk {chunk_num}/{total_chunks} ({len(chunk)} items)")
            
            # Process titles with error handling and status tracking
            chunk_result = await process_titles_async(
                chunk, 
                column_name='Title',
                status_column='genTitle_Status',
                batch_size=20, 
                delay=0.1
            )
            
            # Initialize description status for new entries
            chunk_result = chunk_result.assign(genDesc_Status='Pending')
            
            # Upload this chunk to Delta Table
            logger.info(f"Uploading chunk {chunk_num} results to Delta Table")
            azs.upsert_delta_table(
                df=chunk_result, 
                target_path=genai_path, 
                mode='append',
                convert_to_str=False
            )
            
            total_processed += len(chunk)
            chunk_elapsed = time.time() - chunk_start_time
            
            logger.info(f"Chunk {chunk_num} completed in {chunk_elapsed:.2f}s. Total processed: {total_processed}/{len(x)}")
            
            if chunk_num < total_chunks:
                await asyncio.sleep(0.1)  

        main_elapsed = time.time() - main_start_time
        logger.info(f"Main process completed successfully in {main_elapsed:.2f}s")
        logger.info(f"Total records processed: {total_processed}")
        azs.delta_table_cleanup(path=genai_path)
        
    except Exception as e:
        main_elapsed = time.time() - main_start_time
        logger.error(f"Error in main process after {main_elapsed:.2f}s: {str(e)}")
        raise


# Run the async main function
if __name__ == "__main__":
    logger.info("Script started")
    try:
        asyncio.run(generate_title())
        logger.info("Script completed successfully")
    except Exception as e:
        logger.error(f"Script failed: {str(e)}")
        raise
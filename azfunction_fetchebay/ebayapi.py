import asyncio
import base64
import logging
import os
import time
from httpx import Client
from dataclasses import dataclass, field
from urllib.parse import urljoin
from os import getenv
from dotenv import load_dotenv
from urllib.parse import quote
from math import ceil
from utils import azure_storage_utility as azs



logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)


load_dotenv()
container_name = os.getenv('CONTAINER_NAME')
account_name = os.getenv('ACCOUNT_NAME')
search_summary_path = f"abfs://{container_name}@{account_name}.dfs.core.windows.net/Files/Raw Detail/Search Summary"
item_detail_path = f"abfs://{container_name}@{account_name}.dfs.core.windows.net/Files/Raw Detail/Item Detail"
not_found_path = f"abfs://{container_name}@{account_name}.dfs.core.windows.net/Files/Raw Detail/Not Found"

@dataclass
class EbayAPI():
    api_base_url: str = 'https://api.ebay.com'
    ebay_access_token: str = None
    active_api_key_index: int = 0
    api_keys: list = field(default_factory=list)
    access_tokens: dict = field(default_factory=dict)
    rate_limited_keys: set = field(default_factory=set)

    def __post_init__(self):
        """Initialize multiple API keys from environment variables"""
        self.api_keys = []
        for i in range(1, 3):  # Support up to 2 API keys
            client_id = os.getenv(f'CLIENT_ID_{i}')
            client_secret = os.getenv(f'CLIENT_SECRET_{i}')
            if client_id and client_secret:
                self.api_keys.append({
                    'client_id': client_id,
                    'client_secret': client_secret,
                    'index': i
                })
                logger.info(f"Loaded API key set {i}")
        
        if not self.api_keys:
            # Fallback to original keys without suffix
            client_id = os.getenv('CLIENT_ID')
            client_secret = os.getenv('CLIENT_SECRET')
            if client_id and client_secret:
                self.api_keys.append({
                    'client_id': client_id,
                    'client_secret': client_secret,
                    'index': 0
                })
                logger.info("Loaded default API key set")
        
        if not self.api_keys:
            raise ValueError("No API keys found in environment variables")
        
        logger.info(f"Initialized with {len(self.api_keys)} API key(s)")

    def get_current_api_key(self):
        """Get the currently active API key"""
        if self.active_api_key_index < len(self.api_keys):
            return self.api_keys[self.active_api_key_index]
        return None

    def switch_api_key(self):
        """Switch to the next available API key"""
        current_key = self.get_current_api_key()
        if current_key:
            self.rate_limited_keys.add(current_key['index'])
            logger.warning(f"API key {current_key['index']} hit rate limit, switching...")
        
        # Find next non-rate-limited key
        for i in range(len(self.api_keys)):
            self.active_api_key_index = (self.active_api_key_index + 1) % len(self.api_keys)
            next_key = self.api_keys[self.active_api_key_index]
            if next_key['index'] not in self.rate_limited_keys:
                logger.info(f"Switched to API key {next_key['index']}")
                # Set the access token for the new key if available
                if next_key['index'] in self.access_tokens:
                    self.ebay_access_token = self.access_tokens[next_key['index']]
                else:
                    # Need to get a new access token for this key
                    self.ebay_access_token = None
                return True
        
        logger.error("All API keys have hit rate limits")
        return False

    def reset_rate_limits(self):
        """Reset rate limit tracking (can be called periodically)"""
        self.rate_limited_keys.clear()
        logger.info("Reset rate limit tracking for all API keys")

    # Authentication
    def configure_consent_request(self):
        """
        Configure the eBay OAuth2 consent request.

        Returns:
            response (httpx.Response): The HTTP response from the consent request.

        Example (Jupyter):
            eapi = EbayAPI()
            resp = eapi.configure_consent_request()
            print(resp.url)
        """
        logger.info('Configuring consent request...')
        endpoint = 'https://auth.ebay.com/oauth2/authorize'
        scope = 'https://api.ebay.com/oauth/api_scope'
        
        current_key = self.get_current_api_key()
        if not current_key:
            raise ValueError("No API key available")
        
        params = {
            'client_id': current_key['client_id'],
            'locale': 'en-US',
            'redirect_uri': os.getenv('RU_NAME'),
            'response_type': 'code',
            'scope': quote(scope)
        }
        logger.info(f'Consent request params: {params}')
        with Client(follow_redirects=True) as client:
            logger.info('Sending consent request...')
            response = client.get(endpoint, params=params)

        logger.info('Consent request completed.')
        return response

    def access_token(self, force_new=False):
        """
        Obtain an OAuth2 access token from eBay.
        
        Args:
            force_new (bool): Force getting a new token even if one exists
            
        Returns:
            response (httpx.Response): The HTTP response containing the access token.
        """
        current_key = self.get_current_api_key()
        if not current_key:
            raise ValueError("No API key available")
        
        # Check if we already have a token for this key
        if not force_new and current_key['index'] in self.access_tokens:
            logger.info(f"Using cached access token for API key {current_key['index']}")
            self.ebay_access_token = self.access_tokens[current_key['index']]
            return type('obj', (object,), {'json': lambda: {'access_token': self.ebay_access_token}})()
        
        logger.info(f'Requesting access token for API key {current_key["index"]}...')
        client_id = current_key['client_id']
        client_secret = current_key['client_secret']

        credentials = f"{client_id}:{client_secret}"
        encoded_credentials = base64.b64encode(credentials.encode("utf-8")).decode("utf-8")

        url = "https://api.ebay.com/identity/v1/oauth2/token"
        headers = {
            "Content-Type": "application/x-www-form-urlencoded",
            "Authorization": f"Basic {encoded_credentials}"
        }
        data = {
            "grant_type": "client_credentials",
            "scope": "https://api.ebay.com/oauth/api_scope"
        }
        logger.info(f'Successfully encoded credentials for access token request.')

        max_retries = 3
        for attempt in range(max_retries):
            try:
                with Client() as client:
                    logger.info('Sending access token request...')
                    response = client.post(url, headers=headers, data=data)
                
                if response.status_code == 200:
                    token = response.json()['access_token']
                    self.access_tokens[current_key['index']] = token
                    self.ebay_access_token = token
                    logger.info(f'Access token request completed successfully for API key {current_key["index"]}.')
                    return response
                elif response.status_code == 429:
                    logger.warning(f"Rate limit hit during authentication for API key {current_key['index']}")
                    if self.switch_api_key():
                        continue
                    else:
                        raise Exception("All API keys exhausted during authentication")
                else:
                    logger.error(f"Authentication failed with status {response.status_code}")
                    return response
            except Exception as e:
                logger.error(f"Error during authentication attempt {attempt + 1}: {str(e)}")
                if attempt < max_retries - 1:
                    time.sleep(2 ** attempt)
                    continue
                raise

        logger.error('Access token request failed after all retries.')
        return response
    
    def search(self, q=None, category_id=None, limit=25, offset=0, sort=None, all_data=False, min_price=None, max_price=None, daily_data=False):
        """
        Search eBay items by query or category with optional date filtering for the last 3 days.
        Enhanced with API key switching on rate limits.
        """
        if daily_data:
            sort = 'newlyListed'
            logger.info('daily_data=True: automatically setting sort to "newlyListed"')
        
        logger.info(f'Starting search with q={q}, category_id={category_id}, limit={limit}, offset={offset}, sort={sort}, all_data={all_data}, min_price={min_price}, max_price={max_price}, daily_data={daily_data}...')
        endpoint = urljoin(self.api_base_url, '/buy/browse/v1/item_summary/search')
        
        params = {
            'limit': limit,
            'offset': offset
        }
        if q:
            params['q'] = q
        if category_id:
            params['category_ids'] = category_id
        if sort:
            params['sort'] = sort
        
        if min_price is not None or max_price is not None:
            price_min_str = str(min_price) if min_price is not None else ""
            price_max_str = str(max_price) if max_price is not None else ""
            price_filter = f'price:[{price_min_str}..{price_max_str}]'
            params['filter'] = f'{price_filter},priceCurrency:USD'
            logger.info(f'Applied price filter: {params["filter"]}')
        
        if daily_data:
            from datetime import datetime, timedelta
            today = datetime.utcnow()
            three_days_ago = today - timedelta(days=3)
            date_filter = f'itemStartDate:[{three_days_ago.strftime("%Y-%m-%dT%H:%M:%SZ")}..{today.strftime("%Y-%m-%dT%H:%M:%SZ")}]'
            if 'filter' in params:
                params['filter'] += f',{date_filter}'
            else:
                params['filter'] = date_filter
            logger.info(f'Applied date filter for last 3 days: {params["filter"]}')
        
        logger.info(f'Search params: {params}')

        max_retries = 3
        for attempt in range(max_retries):
            try:
                # Ensure we have a valid token
                if not self.ebay_access_token:
                    self.access_token()
                
                headers = {
                    'Authorization': f"Bearer {self.ebay_access_token}",
                    'X-EBAY-C-MARKETPLACE-ID': 'EBAY_US',
                }
                
                with Client(headers=headers) as client:
                    logger.info('Sending search request...')
                    response = client.get(endpoint, params=params)

                    logger.info('Search request completed.')
                    
                    if response.status_code == 429:
                        logger.warning(f"Rate limit hit (429) in search")
                        if self.switch_api_key():
                            continue
                        else:
                            raise Exception("All API keys hit rate limit")
                    elif response.status_code == 401:
                        logger.warning("Authentication error (401), refreshing token...")
                        self.access_token(force_new=True)
                        continue
                    
                    total = 0
                    if response.status_code == 200:
                        response_json = response.json()
                        total = response_json.get('total', 0)
                        logger.info(f'Total items found: {total}')
                        
                        if all_data and total > 0:
                            logger.info(f'Fetching all {total} items using pagination...')
                            all_items = []
                            
                            if 'itemSummaries' in response_json:
                                all_items.extend(response_json['itemSummaries'])
                                
                            pages_needed = ceil(total / limit) - 1  
                            
                            # Fetch remaining pages with rate limit handling
                            for page in range(1, pages_needed + 1):
                                current_offset = offset + (page * limit)
                                logger.info(f'Fetching page {page+1} with offset {current_offset}...')
                                
                                page_params = params.copy()
                                page_params['offset'] = current_offset
                                
                                page_retry = 0
                                while page_retry < 3:
                                    headers['Authorization'] = f"Bearer {self.ebay_access_token}"
                                    page_response = client.get(endpoint, params=page_params, headers=headers)
                                    
                                    if page_response.status_code == 200:
                                        page_data = page_response.json()
                                        if 'itemSummaries' in page_data:
                                            all_items.extend(page_data['itemSummaries'])
                                            logger.info(f'Added {len(page_data["itemSummaries"])} items from page {page+1}')
                                        break
                                    elif page_response.status_code == 429:
                                        logger.warning(f'Rate limit hit on page {page+1}')
                                        if self.switch_api_key():
                                            page_retry += 1
                                            continue
                                        else:
                                            logger.error("All API keys exhausted during pagination")
                                            return {'total': total, 'items': all_items}
                                    else:
                                        logger.error(f'Failed to fetch page {page+1}, status code: {page_response.status_code}')
                                        break
                            
                            logger.info(f'Successfully fetched all {len(all_items)} items')
                            return {'total': total, 'items': all_items}
                
                return {'response': response, 'total': total}
                
            except Exception as e:
                if "All API keys hit rate limit" in str(e):
                    raise
                logger.error(f"Error in search attempt {attempt + 1}: {str(e)}")
                if attempt < max_retries - 1:
                    time.sleep(2 ** attempt)
                    continue
                raise
        
        return {'response': response, 'total': 0}

    async def asearch(self, aclient, sem_limit, q=None, category_id=None, limit=25, offset=0, sort=None, all_data=False, min_price=None, max_price=None):
        """
        Asynchronously search eBay items by query or category.

        Args:
            aclient (AsyncClient): An instance of httpx.AsyncClient.
            sem_limit (asyncio.Semaphore): Semaphore for concurrency control.
            q (str, optional): Search query.
            category_id (str, optional): eBay category ID.
            limit (int): Number of results per page.
            offset (int): Offset for pagination.
            sort (str, optional): Sort order.
            all_data (bool): If True, fetches all available data by paginating through results in parallel.
            min_price (float, optional): Minimum price filter.
            max_price (float, optional): Maximum price filter.

        Returns:
            dict: Contains two keys:
                - 'items': List of item summaries.
                - 'total': The total number of matching items.

        Example (Jupyter):
            async with AsyncClient(headers=headers) as aclient:
                sem = asyncio.Semaphore(5)
                result = await eapi.asearch(aclient, sem, q='laptop', limit=10, all_data=True)
                print(f"Found {result['total']} items, retrieved {len(result['items'])}")
        """
        logger.info(f'Starting async search with q={q}, category_id={category_id}, limit={limit}, offset={offset}, sort={sort}, all_data={all_data}, min_price={min_price}, max_price={max_price}...')
        endpoint = urljoin(self.api_base_url, '/buy/browse/v1/item_summary/search')

        headers = {
            'Authorization': f"Bearer {self.ebay_access_token}",
            'X-EBAY-C-MARKETPLACE-ID': 'EBAY_US',
        }

        logger.info(f'Async search headers: {headers}')
        params = {
            'limit': limit,
            'offset': offset
        }
        if q:
            params['q'] = q
        if category_id:
            params['category_ids'] = category_id
        if sort:
            params['sort'] = sort

        if min_price is not None or max_price is not None:
            price_min_str = str(min_price) if min_price is not None else ""
            price_max_str = str(max_price) if max_price is not None else ""
            price_filter = f'price:[{price_min_str}..{price_max_str}]'
            params['filter'] = f'{price_filter},priceCurrency:USD'
            logger.info(f'Applied price filter: {params["filter"]}')

        logger.info(f'Async search params: {params}')

        async def fetch_page_with_retry(page_offset, max_retries=3):
            page_params = params.copy()
            page_params['offset'] = page_offset
            
            for attempt in range(max_retries):
                try:
                    # Ensure we have a valid token
                    if not self.ebay_access_token:
                        logger.info("No access token available, getting new token...")
                        self.access_token()
                    
                    headers['Authorization'] = f"Bearer {self.ebay_access_token}"
                    
                    async with sem_limit:
                        await asyncio.sleep(0.5)
                        page_response = await aclient.get(endpoint, headers=headers, params=page_params, follow_redirects=True)
                        
                        if page_response.status_code == 200:
                            page_data = page_response.json()
                            logger.info(f'Successfully fetched page with offset {page_offset}')
                            return page_data.get('itemSummaries', [])
                        elif page_response.status_code == 429:
                            current_key = self.get_current_api_key()
                            logger.warning(f'Rate limit hit (429) for offset {page_offset} with API key {current_key["index"] if current_key else "unknown"}')
                            
                            # Try switching API key
                            if self.switch_api_key():
                                # Get new token for the switched key if needed
                                if not self.ebay_access_token:
                                    self.access_token()
                                headers['Authorization'] = f"Bearer {self.ebay_access_token}"
                                continue
                            else:
                                logger.error("All API keys exhausted, stopping")
                                raise Exception("All API keys hit rate limit")
                        elif page_response.status_code == 401:
                            logger.warning(f'Authentication error (401) for offset {page_offset}, refreshing token...')
                            self.access_token(force_new=True)
                            headers['Authorization'] = f"Bearer {self.ebay_access_token}"
                            continue
                        else:
                            logger.error(f'Failed to fetch page with offset {page_offset}, status code: {page_response.status_code}')
                            return []
                            
                except Exception as e:
                    if "All API keys hit rate limit" in str(e):
                        raise
                    logger.error(f'Exception fetching page with offset {page_offset}, attempt {attempt + 1}: {str(e)}')
                    if attempt < max_retries - 1:
                        await asyncio.sleep((2 ** attempt) * 2)
                        continue
                    return []

        max_retries = 3
        for attempt in range(max_retries):
            try:
                # Ensure we have a valid token
                if not self.ebay_access_token:
                    logger.info("No access token available, getting new token...")
                    self.access_token()
                
                headers['Authorization'] = f"Bearer {self.ebay_access_token}"
                
                async with sem_limit:
                    await asyncio.sleep(0.5)  
                    initial_response = await aclient.get(endpoint, headers=headers, params=params, follow_redirects=True)
                    
                    if initial_response.status_code == 200:
                        break
                    elif initial_response.status_code == 429:
                        current_key = self.get_current_api_key()
                        logger.warning(f'Rate limit hit (429) on initial request with API key {current_key["index"] if current_key else "unknown"}')
                        
                        if self.switch_api_key():
                            if not self.ebay_access_token:
                                self.access_token()
                            continue
                        else:
                            logger.error("All API keys exhausted")
                            raise Exception("All API keys hit rate limit")
                    elif initial_response.status_code == 401:
                        logger.warning('Authentication error (401) on initial request, refreshing token...')
                        self.access_token(force_new=True)
                        continue
                    else:
                        logger.error(f'Initial request failed with status code: {initial_response.status_code}')
                        return {'items': [], 'total': 0}
                        
            except Exception as e:
                if "All API keys hit rate limit" in str(e):
                    raise
                logger.error(f'Exception on initial request, attempt {attempt + 1}: {str(e)}')
                if attempt < max_retries - 1:
                    await asyncio.sleep((2 ** attempt) * 2)
                    continue
                return {'items': [], 'total': 0}
        else:
            logger.error(f'Failed initial request after {max_retries} attempts')
            return {'items': [], 'total': 0}
        
        logger.info(f'Initial fetch completed.')
        
        response_json = initial_response.json()
        total = response_json.get('total', 0)
        logger.info(f'Total items found: {total}')
        
        if not all_data:
            itemSummaries = response_json.get('itemSummaries', [])
            return {'items': itemSummaries, 'total': total}
        
        if total > 0:
            logger.info(f'Fetching all {total} items using async pagination...')
            pages_needed = ceil(total / limit)
            tasks = []
            for page in range(pages_needed):
                page_offset = offset + (page * limit)
                tasks.append(fetch_page_with_retry(page_offset))
            
            results = await asyncio.gather(*tasks)
            
            all_items = [item for page_items in results for item in page_items]
            
            logger.info(f'Successfully fetched all {len(all_items)} items asynchronously')
            return {'items': all_items, 'total': total }
        
        return {'items': [], 'total': total}

    def get_detail_id(self, id_column='itemId',targetexists=True):
        """
        Extract item IDs from a Delta Table and fetch their details from eBay.

        Args:
            id_column (str): Column name containing item IDs.
            targetexists (bool): If True, checks if the target Delta table exists to avoid duplicates.

        Returns:
            list: List of item detail JSONs.

        """
        logger.info(f'Extracting detail IDs from DataFrame with column {id_column}...')

        df_1_worksheet = azs.read_delta_table(f"{search_summary_path}", columns=[id_column])
        if id_column not in df_1_worksheet.columns:
            logger.error(f'Column {id_column} not found in DataFrame.')
            return []
        if targetexists:
            df_2_worksheet = azs.read_delta_table(f"{item_detail_path}", columns=[id_column])
            if id_column not in df_2_worksheet.columns:
                logger.warning(f'Column {id_column} not found in target worksheet. Using all IDs from base worksheet.')
                diff_df = df_1_worksheet
            else:
                diff_df = df_1_worksheet[~df_1_worksheet[id_column].isin(df_2_worksheet[id_column])]
        else:
            logger.info(f'No target worksheet specified, using all IDs from base worksheet.')
            diff_df = df_1_worksheet

        detail_ids = diff_df[id_column].tolist()
        logger.info(f'Extracted {len(detail_ids)} detail IDs.')

        if not detail_ids:
            logger.warning('No detail IDs found in the DataFrame.')
            return []
        else:
            logger.info(f'Item IDs stored in list.')

        details = []
        for itemId in detail_ids:
            endpoint = urljoin(self.api_base_url, f'/buy/browse/v1/item/{itemId}')
            headers = {
                'Authorization': f"Bearer {self.ebay_access_token}",
                'X-EBAY-C-MARKETPLACE-ID': 'EBAY_US',
            }
            logger.info(f'Fetching details for itemId: {itemId}')
            with Client(headers=headers) as client:
                response = client.get(endpoint)
            if response.status_code == 200:
                logger.info(f'Successfully fetched details for itemId: {itemId}')
                details.append(response.json())
            else:
                logger.error(f'Failed to fetch details for itemId: {itemId}, status code: {response.status_code}')

        logger.info(f'Fetched details for {len(details)} items.')
        return details

    def get_rate_limits(self, api_name='Browse', api_context='buy'):
        """
        Get current rate limit status for a specific API.
        
        Args:
            api_name: The API name (e.g., 'Browse')
            api_context: The API context (e.g., 'buy')
            
        Returns:
            dict: Rate limit information including count, limit, remaining, and reset time
        """
        endpoint = 'https://api.ebay.com/developer/analytics/v1_beta/rate_limit/'
        params = {
            'api_name': api_name,
            'api_context': api_context
        }
        
        # Ensure we have a valid token
        if not self.ebay_access_token:
            self.access_token()
        
        headers = {
            'Authorization': f"Bearer {self.ebay_access_token}",
        }
        
        try:
            with Client() as client:
                response = client.get(endpoint, params=params, headers=headers)
                
                if response.status_code == 200:
                    data = response.json()
                    # Parse the rate limit data
                    for api in data.get('rateLimits', []):
                        if api.get('apiName') == api_name and api.get('apiContext') == api_context:
                            for resource in api.get('resources', []):
                                if resource.get('name') == f'{api_context}.browse':
                                    rates = resource.get('rates', [])
                                    if rates:
                                        # Get the daily rate limit (86400 seconds)
                                        daily_rate = next((r for r in rates if r.get('timeWindow') == 86400), rates[0])
                                        return {
                                            'count': daily_rate.get('count', 0),
                                            'limit': daily_rate.get('limit', 0),
                                            'remaining': daily_rate.get('remaining', 0),
                                            'reset': daily_rate.get('reset', ''),
                                            'api_key_index': self.get_current_api_key()['index']
                                        }
                    logger.warning(f"No rate limit data found for {api_context}.{api_name}")
                    return None
                else:
                    logger.error(f"Failed to get rate limits: {response.status_code}")
                    return None
        except Exception as e:
            logger.error(f"Error getting rate limits: {str(e)}")
            return None
    
    def check_all_keys_rate_limits(self):
        """
        Check rate limits for all available API keys and return their status.
        
        Returns:
            list: List of rate limit info for each API key
        """
        rate_limits = []
        original_key_index = self.active_api_key_index
        original_token = self.ebay_access_token
        
        for i, api_key in enumerate(self.api_keys):
            # Only switch and get new token if necessary
            if i != self.active_api_key_index or api_key['index'] not in self.access_tokens:
                self.active_api_key_index = i
                # Check if we already have a token for this key
                if api_key['index'] in self.access_tokens:
                    self.ebay_access_token = self.access_tokens[api_key['index']]
                else:
                    self.ebay_access_token = None  # Force getting new token for this key
            
            rate_limit = self.get_rate_limits()
            if rate_limit:
                rate_limit['api_key'] = api_key
                rate_limits.append(rate_limit)
                logger.info(f"API key {api_key['index']}: {rate_limit['remaining']}/{rate_limit['limit']} calls remaining")
        
        # Restore original API key and token
        self.active_api_key_index = original_key_index
        self.ebay_access_token = original_token
        
        return rate_limits
    
    def select_best_api_key(self, calls_needed=None):
        """
        Select the API key with the most remaining calls.
        
        Args:
            calls_needed: Number of calls needed (optional)
            
        Returns:
            bool: True if a suitable key was found, False otherwise
        """
        # If we only have one API key, no need to check
        if len(self.api_keys) == 1:
            return True
            
        # First check current key
        current_rate_limit = self.get_rate_limits()
        if current_rate_limit:
            if not calls_needed or current_rate_limit['remaining'] >= calls_needed:
                logger.info(f"Current API key {self.get_current_api_key()['index']} has sufficient calls remaining ({current_rate_limit['remaining']})")
                return True
        
        # Only check all keys if current key is insufficient
        logger.info("Current API key insufficient, checking all keys...")
        rate_limits = self.check_all_keys_rate_limits()
        
        if not rate_limits:
            logger.error("Could not retrieve rate limits for any API key")
            return False
        
        # Sort by remaining calls (descending)
        rate_limits.sort(key=lambda x: x['remaining'], reverse=True)
        
        # Find the best key
        best_key = None
        for rl in rate_limits:
            if calls_needed and rl['remaining'] < calls_needed:
                logger.info(f"API key {rl['api_key_index']} has {rl['remaining']} calls remaining, but need {calls_needed}")
                continue
            if rl['remaining'] > 0:
                best_key = rl
                break
        
        if best_key:
            # Switch to the best key
            for i, api_key in enumerate(self.api_keys):
                if api_key['index'] == best_key['api_key_index']:
                    self.active_api_key_index = i
                    # Use cached token if available
                    if api_key['index'] in self.access_tokens:
                        self.ebay_access_token = self.access_tokens[api_key['index']]
                    else:
                        self.ebay_access_token = None
                    logger.info(f"Selected API key {api_key['index']} with {best_key['remaining']} calls remaining")
                    return True
        
        logger.error("No API keys have sufficient remaining calls")
        return False

    async def aget_detail_id(self, aclient, sem_limit, not_found_path=True, targetexists=True, id_column='itemId', limit=1000):
        """
        Asynchronously extract item IDs from a CSV and fetch their details from eBay.
        Enhanced with rate limit checking and intelligent API key switching.
        """
        logger.info(f'Extracting detail IDs from DataFrame with column {id_column}...')
        df_1_worksheet = azs.read_delta_table(f"{search_summary_path}", columns=[id_column])
        if id_column not in df_1_worksheet.columns:
            logger.error(f'Column {id_column} not found in DataFrame.')
            return [], []
            
        already_processed_ids = set()
        if targetexists:
            try:
                df_2_worksheet = azs.read_delta_table(f"{item_detail_path}", columns=[id_column])
                if id_column in df_2_worksheet.columns:
                    already_processed_ids.update(df_2_worksheet[id_column].astype(str).tolist())
                    logger.info(f'Found {len(already_processed_ids)} existing items in target worksheet.')
                else:
                    logger.warning(f'Column {id_column} not found in target worksheet.')
            except Exception as e:
                logger.warning(f'Error accessing target worksheet: {e}. Using all IDs from base worksheet.')
        
        not_found_ids = set()
        
        if not_found_path:
            try:
                df_not_found = azs.read_delta_table(not_found_path if isinstance(not_found_path, str) else f"{not_found_path}", columns=[id_column])
                if id_column in df_not_found.columns:
                    not_found_ids.update(df_not_found[id_column].astype(str).tolist())
                    logger.info(f'Found {len(not_found_ids)} items in not found worksheet.')
                else:
                    logger.warning(f'Column {id_column} not found in not found worksheet.')
            except Exception as e:
                logger.warning(f'Error accessing not found worksheet: {e}')
        
        all_excluded_ids = already_processed_ids.union(not_found_ids)
        diff_df = df_1_worksheet[~df_1_worksheet[id_column].astype(str).isin(all_excluded_ids)]
        
        diff_df = diff_df[diff_df[id_column] != id_column]
        diff_df = diff_df[diff_df[id_column].notna()]
        diff_df = diff_df[diff_df[id_column].astype(str).str.strip() != ''] 
        
        if limit:
            diff_df = diff_df.head(limit)
            
        detail_ids = diff_df[id_column].tolist()
        detail_ids = [str(item_id).strip() for item_id in detail_ids if str(item_id).strip() and str(item_id).strip() != id_column]
        logger.info(f'Extracted {len(detail_ids)} new detail IDs to process.')
        if not detail_ids:
            logger.warning('No new detail IDs found to process.')
            return [], []
        else:
            logger.info(f'Item IDs stored in list.')
        # Add a lock for API key switching to prevent race conditions
        api_key_lock = asyncio.Lock()
        rate_limit_event = asyncio.Event()
        rate_limit_event.set()  # Initially not rate limited
        
        async def fetch_detail(itemId):
            endpoint = urljoin(self.api_base_url, f'/buy/browse/v1/item/{itemId}')
            max_retries = 3
            retry_count = 0
            
            while retry_count < max_retries:
                try:
                    # Wait if rate limit is being handled
                    await rate_limit_event.wait()
                    
                    # Ensure we have a valid token
                    if not self.ebay_access_token:
                        async with api_key_lock:
                            if not self.ebay_access_token:  # Double check after acquiring lock
                                logger.info("No access token available, getting new token...")
                                self.access_token()
                    
                    headers = {
                        'Authorization': f"Bearer {self.ebay_access_token}",
                        'X-EBAY-C-MARKETPLACE-ID': 'EBAY_US',
                    }
                    
                    async with sem_limit:
                        response = await aclient.get(endpoint, headers=headers, follow_redirects=True)
                        await asyncio.sleep(0.1)  # Small delay between requests
                    
                    if response.status_code == 200:
                        logger.debug(f'Successfully fetched details for itemId: {itemId}')
                        return {'status': 'success', 'itemId': itemId, 'data': response.json()}
                    elif response.status_code == 404:
                        logger.debug(f'Item not found (404) for itemId: {itemId}')
                        return {'status': 'not_found', 'itemId': itemId}
                    elif response.status_code == 429:
                        # Handle rate limit with lock to prevent multiple switches
                        async with api_key_lock:
                            current_key = self.get_current_api_key()
                            if current_key and current_key['index'] not in self.rate_limited_keys:
                                # This key just hit rate limit
                                logger.warning(f'Rate limit exceeded (429) for itemId: {itemId} with API key {current_key["index"]}')
                                
                                # Pause all other requests
                                rate_limit_event.clear()
                                
                                # Try switching API key
                                if self.switch_api_key():
                                    # Get new token for the switched key if needed
                                    if not self.ebay_access_token:
                                        self.access_token()
                                    new_key = self.get_current_api_key()
                                    logger.info(f"Switched to API key {new_key['index'] if new_key else 'None'}, retrying itemId: {itemId}")
                                    
                                    # Resume other requests
                                    rate_limit_event.set()
                                    retry_count += 1
                                    await asyncio.sleep(0.5)  # Small delay after switching
                                    continue
                                else:
                                    logger.error("All API keys exhausted - cannot process more items")
                                    rate_limit_event.set()  # Resume to let other requests finish
                                    return {'status': 'all_keys_exhausted', 'itemId': itemId}
                            else:
                                # Already know this key is rate limited
                                return {'status': 'all_keys_exhausted', 'itemId': itemId}
                    elif response.status_code == 401:
                        async with api_key_lock:
                            logger.warning(f'Authentication error (401) for itemId: {itemId}, refreshing token...')
                            self.access_token(force_new=True)
                        retry_count += 1
                        continue
                    else:
                        logger.error(f'Failed to fetch details for itemId: {itemId}, status code: {response.status_code}')
                        # Check if response body contains rate limit information
                        try:
                            error_body = response.text
                            if 'rate limit' in error_body.lower() or 'too many requests' in error_body.lower():
                                logger.warning(f'Rate limit detected in response body for itemId: {itemId}')
                                async with api_key_lock:
                                    if self.switch_api_key():
                                        if not self.ebay_access_token:
                                            self.access_token()
                                        logger.info(f"Switched to API key {self.get_current_api_key()['index']}, retrying itemId: {itemId}")
                                        retry_count += 1
                                        await asyncio.sleep(0.5)
                                        continue
                                    else:
                                        return {'status': 'all_keys_exhausted', 'itemId': itemId}
                        except:
                            pass
                        return {'status': 'error', 'itemId': itemId, 'status_code': response.status_code}
                except Exception as e:
                    error_str = str(e).lower()
                    if "429" in error_str or "rate limit" in error_str or "too many requests" in error_str:
                        async with api_key_lock:
                            current_key = self.get_current_api_key()
                            logger.warning(f'Rate limit exception for itemId: {itemId} with API key {current_key["index"] if current_key else "unknown"}: {str(e)}')
                            
                            if self.switch_api_key():
                                if not self.ebay_access_token:
                                    self.access_token()
                                logger.info(f"Switched to API key {self.get_current_api_key()['index']}, retrying itemId: {itemId}")
                                retry_count += 1
                                await asyncio.sleep(0.5)
                                continue
                            else:
                                logger.error("All API keys exhausted - cannot process more items")
                                return {'status': 'all_keys_exhausted', 'itemId': itemId}
                    
                    retry_count += 1
                    logger.error(f'Exception while fetching details for itemId: {itemId}: {str(e)}')
                    if retry_count < max_retries:
                        await asyncio.sleep(2 ** retry_count)
                        continue
                    return {'status': 'error', 'itemId': itemId, 'error': str(e)}
            
            logger.error(f'Exhausted all retries for itemId: {itemId}')
            return {'status': 'max_retries', 'itemId': itemId}

        # Process items in smaller chunks to detect rate limits faster
        chunk_size = min(5, limit)  # Process 5 items at a time
        all_tasks = []
        
        for i in range(0, len(detail_ids), chunk_size):
            chunk = detail_ids[i:i + chunk_size]
            chunk_tasks = [fetch_detail(itemId) for itemId in chunk]
            
            # Process chunk and check for rate limits
            chunk_results = await asyncio.gather(*chunk_tasks)
            
            # Check if we hit rate limits in this chunk
            rate_limited = any(r['status'] == 'all_keys_exhausted' for r in chunk_results)
            if rate_limited and len(self.rate_limited_keys) >= len(self.api_keys):
                logger.error("All API keys exhausted. Stopping further processing.")
                # Cancel remaining items
                remaining_items = detail_ids[i + chunk_size:]
                for itemId in remaining_items:
                    all_tasks.append({'status': 'cancelled', 'itemId': itemId})
                all_tasks.extend(chunk_results)
                break
            else:
                all_tasks.extend(chunk_results)
                # Small delay between chunks
                if i + chunk_size < len(detail_ids):
                    await asyncio.sleep(0.5)
        
        logger.info(f'Completed fetching {len(all_tasks)} items...')
        completed = len(all_tasks)
        
        success_results = []
        not_found_results = []
        error_results = []
        cancelled_results = []
        
        # Process results
        for result in all_tasks:
            if result['status'] == 'success':
                success_results.append(result['data'])
            elif result['status'] == 'not_found':
                not_found_results.append(result['itemId'])
            elif result['status'] == 'cancelled':
                cancelled_results.append(result['itemId'])
            else:
                error_results.append(result['itemId'])
        
        logger.info(f'Fetched details for {len(success_results)} items out of {len(detail_ids)} requested.')
        logger.info(f'Found {len(not_found_results)} items that no longer exist on eBay.')
        logger.info(f'Encountered errors for {len(error_results)} items.')
        if cancelled_results:
            logger.info(f'Cancelled {len(cancelled_results)} items due to API key exhaustion.')
        
        return success_results, not_found_results

    async def search_with_price_segmentation(self, aclient, sem_limit, q=None, category_id=None, limit=25, 
                                           price_start=0, price_end=1000, price_increment=10, sort=None):
        """
        Perform searches using price segmentation to overcome the 9999 offset limit.
        Uses dynamic price increments: smaller increments below $2000, larger increments above.
        
        Args:
            aclient (AsyncClient): An instance of httpx.AsyncClient.
            sem_limit (asyncio.Semaphore): Semaphore for concurrency control.
            q (str, optional): Search query.
            category_id (str, optional): eBay category ID.
            limit (int): Number of results per page.
            price_start (float): Starting price for segmentation.
            price_end (float): Ending price for segmentation.
            price_increment (float): Initial price increment (will be adjusted dynamically).
            sort (str, optional): Sort order.
            
        Returns:
            dict: Contains two keys:
                - 'items': Combined list of item summaries from all price segments.
                - 'total': The total number of matching items across all segments.
        """
        logger.info(f'Starting price-segmented search: price range ${price_start}-${price_end} with dynamic increments')
        
        all_items = []
        total_items_count = 0
        
        segments = []
        current_price = price_start
        
        while current_price < price_end:
            if current_price >= 2000:
                current_increment = 1000
            else:
                current_increment = price_increment
                
            next_price = min(current_price + current_increment, price_end)
            segments.append((current_price, next_price))
            current_price = next_price
        
        logger.info(f'Created {len(segments)} price segments for search with dynamic increments')
        
        async def search_segment_with_retry(min_price, max_price, max_retries=3):
            for attempt in range(max_retries):
                try:
                    await asyncio.sleep(1.0)
                    
                    result = await self.asearch(
                        aclient=aclient,
                        sem_limit=sem_limit,
                        q=q,
                        category_id=category_id,
                        limit=limit,
                        offset=0,
                        all_data=True,
                        min_price=min_price,
                        max_price=max_price,
                        sort=sort
                    )
                    return result
                    
                except Exception as e:
                    if "429" in str(e) or "rate limit" in str(e).lower():
                        wait_time = (2 ** attempt) * 5  # Exponential backoff: 5, 10, 20 seconds
                        logger.warning(f"Rate limit hit for segment ${min_price}-${max_price}, waiting {wait_time} seconds before retry {attempt + 1}/{max_retries}")
                        await asyncio.sleep(wait_time)
                        continue
                    else:
                        logger.error(f"Error in segment ${min_price}-${max_price}: {str(e)}")
                        if attempt < max_retries - 1:
                            await asyncio.sleep(2)
                            continue
                        return {'items': [], 'total': 0}
            
            logger.error(f"Failed to process segment ${min_price}-${max_price} after {max_retries} attempts")
            return {'items': [], 'total': 0}
        
        for i, (min_price, max_price) in enumerate(segments):
            increment_info = "($1000 increment)" if min_price >= 2000 else f"(${price_increment} increment)"
            logger.info(f'Searching segment {i+1}/{len(segments)}: ${min_price}-${max_price} {increment_info}')
            
            try:
                segment_result = await search_segment_with_retry(min_price, max_price)
                segment_items = segment_result.get('items', [])
                segment_total = segment_result.get('total', 0)
                
                logger.info(f'Segment ${min_price}-${max_price} returned {len(segment_items)} items (reported total: {segment_total})')
                
                existing_ids = {item.get('itemId') for item in all_items}
                new_items = [item for item in segment_items if item.get('itemId') not in existing_ids]
                
                logger.info(f'Adding {len(new_items)} unique items from segment (filtered out {len(segment_items) - len(new_items)} duplicates)')
                all_items.extend(new_items)
                total_items_count += len(new_items)
                
            except Exception as e:
                logger.error(f"Failed to process segment ${min_price}-${max_price}: {str(e)}")
                continue
        
        logger.info(f'Completed price-segmented search, retrieved {len(all_items)} unique items total')
        
        return {
            'items': all_items,
            'total': len(all_items)
        }

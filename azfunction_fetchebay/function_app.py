import azure.functions as func
import logging
import asyncio
import sys
import os
import json
import time
from datetime import datetime

# Use Azure Functions built-in logger
logger = logging.getLogger(__name__)

# Create the function app with explicit configuration
app = func.FunctionApp(http_auth_level=func.AuthLevel.FUNCTION)


def create_progress_response(status, message, progress=None, data=None):
    """Create a standardized progress response"""
    response_data = {
        "status": status,
        "message": message,
        "timestamp": datetime.utcnow().isoformat(),
        "progress": progress,
        "data": data
    }
    return response_data


@app.route(route="fetchebayapi", auth_level=func.AuthLevel.FUNCTION, methods=["POST"])
def fetchebayapi(req: func.HttpRequest) -> func.HttpResponse:
    """HTTP trigger function for eBay API data fetching"""
    start_time = time.time()
    logger.info('Python HTTP trigger function processed a request.')
    
    try:
        # Import the module only when the function is called
        from fetchebayapi import detail_data_raw, daily_data_summary, initial_search_summary
        logger.info("Successfully imported fetchebayapi module")
    except ImportError as e:
        logger.error(f"ImportError: {str(e)}")
        error_response = create_progress_response("error", f"Import error: {str(e)}")
        return func.HttpResponse(json.dumps(error_response), status_code=500, mimetype="application/json")
    except Exception as e:
        logger.error(f"Unexpected error importing fetchebayapi module: {str(e)}")
        error_response = create_progress_response("error", f"Error importing required modules: {str(e)}")
        return func.HttpResponse(json.dumps(error_response), status_code=500, mimetype="application/json")
    
    try:
        # Parse request parameters
        type_req = None
        limit = None
        
        # Try to get parameters from request body first (POST method)
        try:
            req_body = req.get_json()
            if req_body:
                type_req = req_body.get('type_req')
                limit = req_body.get('limit')
                logger.info(f"Received type_req from body: {type_req}, limit: {limit}")
        except Exception as e:
            logger.warning(f"Could not parse request body as JSON: {str(e)}")
        
        # Fallback to query parameters if not found in body
        if not type_req:
            type_req = req.params.get('type_req')
        if not limit:
            limit = req.params.get('limit')
            
        if not type_req:
            error_response = create_progress_response(
                "error", 
                "Missing required parameter 'type_req'. Please specify 'dailydata', 'initialsummary', or 'detaildata'."
            )
            return func.HttpResponse(json.dumps(error_response), status_code=400, mimetype="application/json")
            
        logger.info(f"Processing request with type_req: {type_req}, limit: {limit}")
        
        # Start processing based on type_req
        if type_req == 'dailydata':
            try:
                logger.info("Starting daily data processing...")
                
                # Step 1: Daily summary
                logger.info("Step 1/2: Running daily data summary...")
                daily_data_summary()
                
                # Step 2: Detail data fetch
                limit = int(limit) if limit else 10
                logger.info(f"Step 2/2: Fetching detail data with limit: {limit}...")
                asyncio.run(detail_data_raw(limit))
                
                execution_time = time.time() - start_time
                success_response = create_progress_response(
                    "completed",
                    f"Daily data fetch completed successfully",
                    {"current_step": "2/2", "percentage": 100},
                    {"limit_processed": limit, "execution_time_seconds": round(execution_time, 2)}
                )
                logger.info(f"Daily data fetch completed in {execution_time:.2f} seconds")
                return func.HttpResponse(json.dumps(success_response), mimetype="application/json")
                
            except Exception as e:
                execution_time = time.time() - start_time
                logger.error(f"Error fetching daily data: {str(e)}", exc_info=True)
                error_response = create_progress_response(
                    "error",
                    f"Error during daily data processing: {str(e)}",
                    data={"execution_time_seconds": round(execution_time, 2)}
                )
                return func.HttpResponse(json.dumps(error_response), status_code=500, mimetype="application/json")
                
        elif type_req == 'initialsummary':
            try:
                logger.info("Starting initial summary data collection...")
                asyncio.run(initial_search_summary())
                
                execution_time = time.time() - start_time
                success_response = create_progress_response(
                    "completed",
                    "Initial summary data collection completed successfully",
                    {"current_step": "1/1", "percentage": 100},
                    {"execution_time_seconds": round(execution_time, 2)}
                )
                logger.info(f"Initial summary completed in {execution_time:.2f} seconds")
                return func.HttpResponse(json.dumps(success_response), mimetype="application/json")
                
            except Exception as e:
                execution_time = time.time() - start_time
                logger.error(f"Error running initial summary: {str(e)}", exc_info=True)
                error_response = create_progress_response(
                    "error",
                    f"Error during initial summary: {str(e)}",
                    data={"execution_time_seconds": round(execution_time, 2)}
                )
                return func.HttpResponse(json.dumps(error_response), status_code=500, mimetype="application/json")
                
        elif type_req == 'detaildata':
            try:
                limit = int(limit) if limit else 10
                logger.info(f"Starting detail data fetch with limit: {limit}...")
                asyncio.run(detail_data_raw(limit))
                
                execution_time = time.time() - start_time
                success_response = create_progress_response(
                    "completed",
                    "Detail data fetch completed successfully",
                    {"current_step": "1/1", "percentage": 100},
                    {"limit_processed": limit, "execution_time_seconds": round(execution_time, 2)}
                )
                logger.info(f"Detail data fetch completed in {execution_time:.2f} seconds")
                return func.HttpResponse(json.dumps(success_response), mimetype="application/json")
                
            except Exception as e:
                execution_time = time.time() - start_time
                logger.error(f"Error fetching detail data: {str(e)}", exc_info=True)
                error_response = create_progress_response(
                    "error",
                    f"Error during detail data fetch: {str(e)}",
                    data={"execution_time_seconds": round(execution_time, 2)}
                )
                return func.HttpResponse(json.dumps(error_response), status_code=500, mimetype="application/json")
        else:
            error_response = create_progress_response(
                "error",
                f"Invalid type_req '{type_req}'. Valid options are: 'dailydata', 'initialsummary', or 'detaildata'."
            )
            return func.HttpResponse(json.dumps(error_response), status_code=400, mimetype="application/json")
            
    except ValueError as e:
        logger.error(f"ValueError: {str(e)}")
        error_response = create_progress_response("error", f"Value error: {str(e)}")
        return func.HttpResponse(json.dumps(error_response), status_code=400, mimetype="application/json")
        
    except Exception as e:
        execution_time = time.time() - start_time
        logger.error(f"Unexpected error: {str(e)}", exc_info=True)
        error_response = create_progress_response(
            "error",
            f"Unexpected error: {str(e)}",
            data={"execution_time_seconds": round(execution_time, 2)}
        )
        return func.HttpResponse(json.dumps(error_response), status_code=500, mimetype="application/json")

import azure.functions as func
import logging
import asyncio
import sys
import os
import json
import time
from datetime import datetime



logger = logging.getLogger(__name__)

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


@app.route(route="transform_raw", auth_level=func.AuthLevel.FUNCTION, methods=["POST"])
def transform_raw(req: func.HttpRequest) -> func.HttpResponse:
    """HTTP trigger function for eBay API data fetching"""
    start_time = time.time()
    logger.info('Python HTTP trigger function processed a request.')
    
    try:
        # Import the module only when the function is called
        from transform_raw import main as main_transform_raw
        logger.info("Successfully imported transform_raw module")
        
        # Run the main function
        main_transform_raw()
        
        elapsed_time = time.time() - start_time
        success_response = create_progress_response(
            "success", 
            f"Transform raw data completed successfully in {elapsed_time:.2f} seconds"
        )
        return func.HttpResponse(json.dumps(success_response), status_code=200, mimetype="application/json")
        
    except ImportError as e:
        logger.error(f"ImportError: {str(e)}")
        error_response = create_progress_response("error", f"Import error: {str(e)}")
        return func.HttpResponse(json.dumps(error_response), status_code=500, mimetype="application/json")
    except Exception as e:
        logger.error(f"Error in transform_raw: {str(e)}")
        error_response = create_progress_response("error", f"Error processing data: {str(e)}")
        return func.HttpResponse(json.dumps(error_response), status_code=500, mimetype="application/json")


@app.route(route="generate_genai", auth_level=func.AuthLevel.FUNCTION, methods=["POST"])
def generate_genai(req: func.HttpRequest) -> func.HttpResponse:
    """HTTP trigger function for generating GenAI data"""
    start_time = time.time()
    logger.info('Python HTTP trigger function processed a request for GenAI generation.') 
    try:
        from transform_detail_format_shopify import run_title_generation, run_description_generation_delta
        asyncio.run(run_title_generation())
        asyncio.run(run_description_generation_delta())
        
        elapsed_time = time.time() - start_time
        success_response = create_progress_response(
            "success", 
            f"GenAI Title generation completed successfully in {elapsed_time:.2f} seconds"
        )
        return func.HttpResponse(json.dumps(success_response), status_code=200, mimetype="application/json")
        
    except ImportError as e:
        logger.error(f"ImportError: {str(e)}")
        error_response = create_progress_response("error", f"Import error: {str(e)}")
        return func.HttpResponse(json.dumps(error_response), status_code=500, mimetype="application/json")
    except Exception as e:
        logger.error(f"Error in generate_genai: {str(e)}")
        error_response = create_progress_response("error", f"Error generating GenAI data: {str(e)}")
        return func.HttpResponse(json.dumps(error_response), status_code=500, mimetype="application/json")


@app.route(route="transform_clean", auth_level=func.AuthLevel.FUNCTION, methods=["POST"])
def transform_clean(req: func.HttpRequest) -> func.HttpResponse:
    """HTTP trigger function for cleaning and transforming data"""
    start_time = time.time()
    logger.info('Python HTTP trigger function processed a request for data transformation.')
    
    try:
        # Import the async function from title_genai module
        from transform_detail_format_shopify import main_progress
        logger.info("Successfully imported title_genai module")
        
        # Run the async function using asyncio.run()
        main_progress()
        
        elapsed_time = time.time() - start_time
        success_response = create_progress_response(
            "success", 
            f"transform clean successfully in {elapsed_time:.2f} seconds"
        )
        return func.HttpResponse(json.dumps(success_response), status_code=200, mimetype="application/json")
        
    except ImportError as e:
        logger.error(f"ImportError: {str(e)}")
        error_response = create_progress_response("error", f"Import error: {str(e)}")
        return func.HttpResponse(json.dumps(error_response), status_code=500, mimetype="application/json")
    except Exception as e:
        logger.error(f"Error in generate_titles: {str(e)}")
        error_response = create_progress_response("error", f"Error generating titles: {str(e)}")
        return func.HttpResponse(json.dumps(error_response), status_code=500, mimetype="application/json")
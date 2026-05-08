import azure.functions as func
import logging
import execution as shopify
import sys

def configure_logging():
    """Configure logging to work properly with Azure Functions"""
    # For Azure Functions, use the built-in logging system
    # Don't override the root logger in Azure environment
    
    # Configure the shopify module logger specifically
    shopify_logger = logging.getLogger('shopify')
    shopify_logger.setLevel(logging.INFO)
    shopify_logger.propagate = True  # Ensure it propagates to root logger
    
    # Configure function logger - use Azure Functions' built-in logger
    func_logger = logging.getLogger('function')
    func_logger.setLevel(logging.INFO)
    func_logger.propagate = True
    
    # Only add custom handlers for local development
    if not any(isinstance(handler, logging.StreamHandler) for handler in logging.getLogger().handlers):
        formatter = logging.Formatter('%(asctime)s [%(name)s] %(levelname)s: %(message)s')
        stream_handler = logging.StreamHandler(sys.stdout)
        stream_handler.setLevel(logging.INFO)
        stream_handler.setFormatter(formatter)
        logging.getLogger().addHandler(stream_handler)
        logging.getLogger().setLevel(logging.INFO)
    
    return func_logger

# Configure logging when module loads
func_logger = configure_logging()

app = func.FunctionApp(http_auth_level=func.AuthLevel.FUNCTION)

@app.route(route="http_trigger")
def http_trigger(req: func.HttpRequest) -> func.HttpResponse:
    func_logger.info('Python HTTP trigger function processed a request.')

    type = req.params.get('type')
    if not type:
        try:
            req_body = req.get_json()
        except ValueError:
            func_logger.warning('Failed to parse JSON body.')
            req_body = None
        if req_body:
            type = req_body.get('type')

    if type == 'import':
        func_logger.info('Starting Shopify import task.')
        try:
            shopify.status_import_files()
            func_logger.info('Shopify import task completed successfully.')
            return func.HttpResponse("Successfully imported data. This HTTP triggered function executed successfully.")
        except Exception as e:
            func_logger.error(f'Error in Shopify import task: {str(e)}')
            return func.HttpResponse(f"Import failed: {str(e)}", status_code=500)
    elif type == 'delete':
        func_logger.info('Starting Delete Products task.')
        try:
            shopify.delete_task()
            func_logger.info('Delete Products task completed successfully.')
            return func.HttpResponse("Successfully executed Delete Products task.")
        except Exception as e:
            func_logger.error(f'Error in Update Files task: {str(e)}')
            return func.HttpResponse(f"Update Files task failed: {str(e)}", status_code=500)
    elif type == 'update_files_status':
        func_logger.info('Starting Update Files task.')
        try:
            shopify.status_update_files()
            func_logger.info('Update Files task completed successfully.')
            return func.HttpResponse("Successfully executed Update Files task.")
        except Exception as e:
            func_logger.error(f'Error in Update Files task: {str(e)}')
            return func.HttpResponse(f"Update Files task failed: {str(e)}", status_code=500)
        
    elif type == 'papilo':
        func_logger.info('Starting SAMPLE task.')
        try:
            shopify.sample_task()
            func_logger.info('SAMPLE task completed successfully.')
            return func.HttpResponse("Successfully executed sample task.")
        except Exception as e:
            func_logger.error(f'Error in SAMPLE task: {str(e)}')
            return func.HttpResponse(f"Sample task failed: {str(e)}", status_code=500)
    elif type == 'update':
        func_logger.info('Starting Update Files task.')
        try:
            shopify.update_files_task()
            func_logger.info('Update Files task completed successfully.')
            return func.HttpResponse("Successfully executed Update Files task.")
        except Exception as e:
            func_logger.error(f'Error in Update Files task: {str(e)}')
            return func.HttpResponse(f"Update Files task failed: {str(e)}", status_code=500)
    else:
        func_logger.info('No valid type provided in request.')
        return func.HttpResponse(
            "This HTTP triggered function executed successfully. Pass a type in the query string or in the request body.",
            status_code=200
        )
    
    
@app.timer_trigger(schedule="30 5 * * *", arg_name="timer", run_on_startup=False)
def daily_delete_task(timer: func.TimerRequest) -> None:
    func_logger.info('Daily Delete Products timer trigger executed.')
    try:
        shopify.daily_delete_task()
        func_logger.info('Daily Delete Products task completed successfully.')
    except Exception as e:
        func_logger.error(f'Error in Daily Delete Products task: {str(e)}')

@app.timer_trigger(schedule="0 6 * * *", arg_name="timer", run_on_startup=False)
def daily_import_files(timer: func.TimerRequest) -> None:
    func_logger.info('Daily Import Files timer trigger executed.')
    try:
        shopify.main_task()
        func_logger.info('Daily Import Files task completed successfully.')
    except Exception as e:
        func_logger.error(f'Error in Daily Import Files task: {str(e)}')

@app.timer_trigger(schedule="0 7 * * *", arg_name="timer", run_on_startup=False)
def daily_update_files(timer: func.TimerRequest) -> None:
    func_logger.info('Daily Update Files timer trigger executed.')
    try:
        shopify.update_files_task()
        func_logger.info('Daily Update Files task completed successfully.')
    except Exception as e:
        func_logger.error(f'Error in Daily Update Files task: {str(e)}')
"""
Esquemas de datos para mensajes entre componentes
"""

def create_question_message(question_text, category="general", retry_count=0):
    """Crear mensaje de pregunta estandarizado"""
    return {
        "question_id": str(uuid.uuid4()),
        "question_text": question_text,
        "category": category,
        "timestamp": datetime.now().isoformat(),
        "retry_count": retry_count,
        "max_retries": 3
    }

def create_response_message(question_data, llm_response, model_used, processing_time):
    """Crear mensaje de respuesta estandarizado"""
    return {
        "question_id": question_data["question_id"],
        "question_text": question_data["question_text"],
        "llm_response": llm_response,
        "model_used": model_used,
        "timestamp": datetime.now().isoformat(),
        "processing_time": processing_time,
        "retry_count": question_data.get("retry_count", 0)
    }

def create_scored_message(response_data, quality_score, score_components):
    """Crear mensaje con score de calidad"""
    return {
        **response_data,
        "quality_score": quality_score,
        "score_components": score_components,
        "score_timestamp": datetime.now().isoformat()
    }

def create_error_message(question_data, error_type, error_message, retry_after=60):
    """Crear mensaje de error"""
    return {
        "question_id": question_data["question_id"],
        "question_text": question_data["question_text"],
        "error_type": error_type,
        "error_message": error_message,
        "timestamp": datetime.now().isoformat(),
        "retry_count": question_data.get("retry_count", 0),
        "retry_after": retry_after
    }

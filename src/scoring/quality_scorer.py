"""
Sistema de scoring mejorado para evaluar calidad de respuestas
"""
import re
from datetime import datetime

class QualityScorer:
    def __init__(self):
        self.quality_indicators = {
            'length_weight': 0.2,
            'structure_weight': 0.3,
            'relevance_weight': 0.3,
            'completeness_weight': 0.2
        }
        
        # Palabras que indican buena estructura
        self.structure_indicators = [
            'primero', 'segundo', 'finalmente', 'por un lado', 'por otro lado',
            'ademas', 'sin embargo', 'por lo tanto', 'en conclusion'
        ]
        
        # Palabras que indican respuesta completa
        self.completeness_indicators = [
            'explicacion', 'detalle', 'analizar', 'considerar', 'importante',
            'clave', 'fundamental', 'esencial'
        ]
    
    def calculate_length_score(self, response):
        """Score basado en longitud de respuesta"""
        length = len(response)
        if length < 20:
            return 0.1
        elif length < 50:
            return 0.3
        elif length < 100:
            return 0.6
        elif length < 200:
            return 0.8
        else:
            return 1.0
    
    def calculate_structure_score(self, response):
        """Score basado en estructura de la respuesta"""
        score = 0
        response_lower = response.lower()
        
        # Verificar indicadores de estructura
        for indicator in self.structure_indicators:
            if indicator in response_lower:
                score += 0.1
        
        # Verificar puntuacion
        sentence_count = len(re.findall(r'[.!?]+', response))
        if sentence_count >= 2:
            score += 0.3
        
        return min(score, 1.0)
    
    def calculate_completeness_score(self, response):
        """Score basado en completitud de la respuesta"""
        score = 0
        response_lower = response.lower()
        
        for indicator in self.completeness_indicators:
            if indicator in response_lower:
                score += 0.2
        
        # Verificar si parece una respuesta completa
        if len(response.split()) > 15:
            score += 0.4
        
        return min(score, 1.0)
    
    def calculate_relevance_score(self, question, response):
        """Score basado en relevancia (simplificado)"""
        # En una implementacion real, usariamos embeddings o NLP
        # Por ahora, verificamos superposicion de palabras clave
        question_words = set(question.lower().split())
        response_words = set(response.lower().split())
        
        common_words = question_words.intersection(response_words)
        if len(question_words) > 0:
            overlap = len(common_words) / len(question_words)
            return min(overlap * 2, 1.0)  # Normalizar
        return 0.5
    
    def calculate_overall_score(self, question, response):
        """Calcular score general de calidad"""
        try:
            length_score = self.calculate_length_score(response)
            structure_score = self.calculate_structure_score(response)
            completeness_score = self.calculate_completeness_score(response)
            relevance_score = self.calculate_relevance_score(question, response)
            
            # Score ponderado
            overall_score = (
                length_score * self.quality_indicators['length_weight'] +
                structure_score * self.quality_indicators['structure_weight'] +
                completeness_score * self.quality_indicators['completeness_weight'] +
                relevance_score * self.quality_indicators['relevance_weight']
            )
            
            score_components = {
                'length_score': length_score,
                'structure_score': structure_score,
                'completeness_score': completeness_score,
                'relevance_score': relevance_score,
                'overall_score': overall_score
            }
            
            return overall_score, score_components
            
        except Exception as e:
            # Fallback a score basico
            basic_score = min(len(response) / 100.0, 1.0)
            return basic_score, {'error': str(e), 'basic_score': basic_score}
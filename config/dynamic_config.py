"""
Configuracion dinamica del sistema - Ajustes en tiempo de ejecucion
"""
import json
import time
from src.shared.utils import setup_logging

class DynamicConfigManager:
    def __init__(self):
        self.logger = setup_logging("DynamicConfig")
        self.config_file = 'config/runtime_config.json'
        self.default_config = {
            'system': {
                'quality_threshold': 0.7,
                'max_retries': 3,
                'processing_delay': 1.0,
                'batch_size': 10
            },
            'kafka': {
                'consumer_timeout': 1000,
                'producer_flush_timeout': 5
            },
            'llm': {
                'mock_delay': 1.0,
                'error_probability': 0.1
            }
        }
        self.load_config()
    
    def load_config(self):
        """Cargar configuracion desde archivo o usar defaults"""
        try:
            with open(self.config_file, 'r') as f:
                self.current_config = json.load(f)
            self.logger.info("Configuracion dinamica cargada")
        except FileNotFoundError:
            self.current_config = self.default_config
            self.save_config()
            self.logger.info("Configuracion por defecto creada")
    
    def save_config(self):
        """Guardar configuracion actual"""
        try:
            with open(self.config_file, 'w') as f:
                json.dump(self.current_config, f, indent=2)
        except Exception as e:
            self.logger.error(f"Error guardando configuracion: {e}")
    
    def update_config(self, section, key, value):
        """Actualizar valor de configuracion"""
        try:
            if section in self.current_config and key in self.current_config[section]:
                old_value = self.current_config[section][key]
                self.current_config[section][key] = value
                self.save_config()
                self.logger.info(f"Config actualizada: {section}.{key} = {value} (antes: {old_value})")
                return True
            else:
                self.logger.error(f"Configuracion no encontrada: {section}.{key}")
                return False
        except Exception as e:
            self.logger.error(f"Error actualizando configuracion: {e}")
            return False
    
    def get_config(self, section, key, default=None):
        """Obtener valor de configuracion"""
        try:
            return self.current_config.get(section, {}).get(key, default)
        except:
            return default
    
    def adjust_quality_threshold_based_on_load(self, current_load):
        """Ajustar umbral de calidad basado en carga del sistema"""
        # Logica adaptativa: en alta carga, ser mas estricto
        if current_load > 0.8:  # 80%+ de carga
            new_threshold = min(0.8, self.get_config('system', 'quality_threshold', 0.7) + 0.1)
            self.update_config('system', 'quality_threshold', new_threshold)
        elif current_load < 0.3:  # Baja carga
            new_threshold = max(0.5, self.get_config('system', 'quality_threshold', 0.7) - 0.1)
            self.update_config('system', 'quality_threshold', new_threshold)

# Instancia global para uso en otros componentes
config_manager = DynamicConfigManager()

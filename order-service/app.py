#!/usr/bin/env python3
"""
Order Service - Microservice responsable de recibir y procesar órdenes
Publica eventos de órdenes a Kafka
"""

import json
import uuid
from datetime import datetime
from flask import Flask, request, jsonify
from kafka import KafkaProducer
import os

app = Flask(__name__)

# Configurar Kafka Producer
KAFKA_BROKER = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Base de datos en memoria
orders = {}


@app.route('/health', methods=['GET'])
def health():
    return jsonify({'status': 'healthy', 'service': 'order-service'}), 200


@app.route('/api/orders', methods=['POST'])
def create_order():
    """Crear una nueva orden"""
    try:
        data = request.json
        order_id = str(uuid.uuid4())
        
        order = {
            'order_id': order_id,
            'customer': data.get('customer'),
            'product': data.get('product'),
            'quantity': data.get('quantity', 1),
            'price': data.get('price', 0),
            'status': 'created',
            'timestamp': datetime.utcnow().isoformat()
        }
        
        # Guardar en memoria
        orders[order_id] = order
        
        # Publicar evento a Kafka
        producer.send('orders', value=order)
        
        print(f"✅ Order created: {order_id}")
        return jsonify(order), 201
    
    except Exception as e:
        print(f"❌ Error creating order: {e}")
        return jsonify({'error': str(e)}), 400


@app.route('/api/orders/<order_id>', methods=['GET'])
def get_order(order_id):
    """Obtener detalles de una orden"""
    order = orders.get(order_id)
    if order:
        return jsonify(order), 200
    return jsonify({'error': 'Order not found'}), 404


@app.route('/api/orders', methods=['GET'])
def list_orders():
    """Listar todas las órdenes"""
    return jsonify(list(orders.values())), 200


if __name__ == '__main__':
    print("🚀 Order Service starting on port 5001...")
    app.run(host='0.0.0.0', port=5001, debug=True)

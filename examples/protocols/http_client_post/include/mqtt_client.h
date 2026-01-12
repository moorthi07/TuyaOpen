/**
 * @file mqtt_client.h
 * @brief MQTT client interface for Tuya SDK applications
 *
 * This header provides the public interface for the MQTT client functionality,
 * including initialization, callback registration, and network state management.
 *
 * @copyright Copyright (c) 2021-2025 Tuya Inc. All Rights Reserved.
 */

#ifndef __MQTT_CLIENT_H__
#define __MQTT_CLIENT_H__

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/**
 * @typedef mqtt_msg_cb_t
 * @brief MQTT message callback type
 * 
 * @param topic The message topic
 * @param payload The message payload
 * @param len The length of the payload
 */
typedef void (*mqtt_msg_cb_t)(const char* topic, const uint8_t* payload, size_t len);

/**
 * @typedef mqtt_client_context_t
 * @brief MQTT client context (opaque type)
 */
typedef struct mqtt_client_context mqtt_client_context_t;

/**
 * @brief Initialize MQTT service
 * 
 * Creates and starts the MQTT service thread. This must be called
 * before any MQTT operations can be performed.
 */
void mqtt_service_init(void);

/**
 * @brief Register MQTT message callback
 * 
 * Registers a callback function to be called when MQTT messages are received.
 * Only one callback can be active at a time.
 *
 * @param cb The callback function
 */
void mqtt_service_register_cb(mqtt_msg_cb_t cb);

/**
 * @brief Update network state
 * 
 * Notifies the MQTT service of changes in network connectivity.
 * The MQTT client will only connect when the network is ready.
 *
 * @param up true if network is connected, false if disconnected
 */
void mqtt_service_network_state(bool up);

#ifdef __cplusplus
}
#endif

#endif // __MQTT_CLIENT_H__

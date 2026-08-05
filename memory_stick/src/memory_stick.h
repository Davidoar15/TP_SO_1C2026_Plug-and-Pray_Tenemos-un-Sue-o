#ifndef MEMORY_STICK_H_
#define MEMORY_STICK_H_

#include <utils/utils.h>
#include <stdint.h>

typedef struct {
    uint8_t*        datos;
    uint32_t        tamanio;
    int             memory_delay_ms;
    pthread_mutex_t mutex;
} t_stick_state;

typedef struct {
    int             fd_cliente;
    t_log*          logger;
    t_stick_state*  stick;
} t_atender_cliente_stick_args;

void ms_informar_tamanio(int fd_km, uint32_t tamanio, uint32_t puerto_escucha);
void* atender_cliente_stick(void* args);
void* atender_km_desde_stick(void* args);

#endif /* MEMORY_STICK_H_ */

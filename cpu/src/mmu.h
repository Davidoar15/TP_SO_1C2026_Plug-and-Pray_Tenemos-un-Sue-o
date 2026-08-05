#ifndef MMU_H_
#define MMU_H_

#include <utils/cpu_protocol.h>

/**
 * @brief Traduce una dirección lógica a dirección física usando la tabla de segmentos local.
 *
 * Calcula num_seg = dir_logica / segment_max_size y desplazamiento = dir_logica % segment_max_size.
 * Busca el segmento correspondiente y verifica que desplazamiento + tamanio <= limite.
 *
 * @param segs           Tabla de segmentos del proceso en ejecución.
 * @param n_segs         Cantidad de entradas en la tabla.
 * @param segment_max_size Tamaño máximo de segmento (recibido de KM vía KM_CONFIG).
 * @param dir_logica     Dirección lógica a traducir.
 * @param tamanio        Tamaño del dato a acceder (para verificar bounds).
 * @param seg_fault      Se pone a true si la traducción falla (segmento inexistente o fuera de límite).
 * @return               Dirección física global, o 0 si seg_fault es true.
 */
uint32_t mmu_traducir(const t_km_segment_descriptor* segs, uint32_t n_segs,
                       uint32_t segment_max_size,
                       uint32_t dir_logica, uint32_t tamanio,
                       bool* seg_fault);

#endif /* MMU_H_ */

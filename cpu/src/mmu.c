#include "mmu.h"

uint32_t mmu_traducir(const t_km_segment_descriptor* segs, uint32_t n_segs,
                       uint32_t segment_max_size,
                       uint32_t dir_logica, uint32_t tamanio,
                       bool* seg_fault) {
    if (segment_max_size == 0 || segs == NULL) {
        *seg_fault = true;
        return 0;
    }

    uint32_t num_seg        = dir_logica / segment_max_size;
    uint32_t desplazamiento = dir_logica % segment_max_size;

    for (uint32_t i = 0; i < n_segs; i++) {
        if (segs[i].id_segmento == num_seg) {
            if (desplazamiento + tamanio > segs[i].limite) {
                *seg_fault = true;
                return 0;
            }
            *seg_fault = false;
            return segs[i].base + desplazamiento;
        }
    }

    *seg_fault = true;
    return 0;
}

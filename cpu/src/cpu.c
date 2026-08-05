#include "cpu.h"
#include "mmu.h"

static void liberar_vector_strings(char** vector) {
    if (vector == NULL) return;

    for (int i = 0; vector[i] != NULL; i++)
        free(vector[i]);

    free(vector);
}


static void loggear_instruccion(t_cpu_runtime* cpu, int pid, const char* instruccion) {
    log_info(cpu->modulo->logger, "## PID: %d - FETCH - Program Counter: %u", pid, cpu->contexto_actual.registros.pc);

    char** partes = string_split((char*) instruccion, " ");
    if (partes == NULL || partes[0] == NULL) {
        log_info(cpu->modulo->logger, "## PID: %d - Ejecutando: %s", pid, instruccion);
        liberar_vector_strings(partes);
        return;
    }

    char* formateado = string_duplicate(partes[0]);
    for (int i = 1; partes[i] != NULL; i++) {
        char* nuevo = string_from_format("%s - %s", formateado, partes[i]);
        free(formateado);
        formateado = nuevo;
    }

    log_info(cpu->modulo->logger, "## PID: %d - Ejecutando: %s", pid, formateado);
    free(formateado);
    liberar_vector_strings(partes);
}

t_cpu_runtime* cpu_crear(t_modulo_config* modulo, char* id_cpu) {
    t_cpu_runtime* cpu = malloc(sizeof(t_cpu_runtime));
    if (cpu == NULL) return NULL;

    cpu->modulo = modulo;
    cpu->id_cpu = string_duplicate(id_cpu);

    cpu->fd_kernel_memory    = -1;
    cpu->fd_kernel_scheduler = -1;

    cpu->contexto_actual.pid    = -1;
    cpu->contexto_actual.activo = false;
    memset(&cpu->contexto_actual.registros, 0, sizeof(t_registros_cpu));
    cpu->syscall_enviada = false;

    cpu->segmentos       = NULL;
    cpu->n_segmentos     = 0;
    cpu->segment_max_size = 0;

    cpu->sticks = list_create();

    return cpu;
}

void cpu_destruir(t_cpu_runtime* cpu) {
    if (cpu == NULL) return;

    if (cpu->fd_kernel_memory    != -1) liberar_conexion(cpu->fd_kernel_memory);
    if (cpu->fd_kernel_scheduler != -1) liberar_conexion(cpu->fd_kernel_scheduler);

    for (int i = 0; i < list_size(cpu->sticks); i++) {
        t_cpu_stick_conn* c = list_get(cpu->sticks, i);
        if (c->fd != -1) liberar_conexion(c->fd);
        free(c);
    }
    list_destroy(cpu->sticks);

    free(cpu->segmentos);
    free(cpu->id_cpu);
    free(cpu);
}

// ============================================================
// Conexión directa a Memory Sticks (MOV_IN/MOV_OUT/COPY_MEM)
// ============================================================

// Le pide a Kernel Memory la tabla de sticks conectados y agrega al cache local
// los que todavía no conocíamos (nunca se sacan: los sticks no se desconectan
// sin que eso dispare BSOD).
static void cpu_refrescar_sticks(t_cpu_runtime* cpu) {
    if (!cpu_enviar_get_sticks(cpu->fd_kernel_memory)) return;

    t_km_stick_info* infos = NULL;
    uint32_t n = 0;
    if (!cpu_recibir_sticks_info(cpu->fd_kernel_memory, &infos, &n)) return;

    for (uint32_t i = 0; i < n; i++) {
        bool existe = false;
        for (int j = 0; j < list_size(cpu->sticks); j++) {
            t_cpu_stick_conn* c = list_get(cpu->sticks, j);
            if (c->base_global == infos[i].base_global) { existe = true; break; }
        }
        if (!existe) {
            t_cpu_stick_conn* c = malloc(sizeof(t_cpu_stick_conn));
            c->base_global = infos[i].base_global;
            c->tamanio     = infos[i].tamanio;
            c->puerto      = infos[i].puerto;
            memcpy(c->ip, infos[i].ip, sizeof(c->ip));
            c->fd = -1;
            list_add(cpu->sticks, c);
        }
    }
    free(infos);
}

static t_cpu_stick_conn* cpu_buscar_stick(t_cpu_runtime* cpu, uint32_t dir_fisica) {
    for (int i = 0; i < list_size(cpu->sticks); i++) {
        t_cpu_stick_conn* c = list_get(cpu->sticks, i);
        if (dir_fisica >= c->base_global && dir_fisica < c->base_global + c->tamanio)
            return c;
    }
    return NULL;
}

// Devuelve el stick que atiende dir_fisica, refrescando la tabla desde KM si hace
// falta (por ejemplo, un stick se conectó después de la última consulta).
static t_cpu_stick_conn* cpu_resolver_stick(t_cpu_runtime* cpu, uint32_t dir_fisica) {
    t_cpu_stick_conn* c = cpu_buscar_stick(cpu, dir_fisica);
    if (c != NULL) return c;

    cpu_refrescar_sticks(cpu);
    return cpu_buscar_stick(cpu, dir_fisica);
}

static bool cpu_asegurar_conexion_stick(t_cpu_runtime* cpu, t_cpu_stick_conn* c) {
    if (c->fd != -1) return true;

    char puerto_str[16];
    snprintf(puerto_str, sizeof(puerto_str), "%u", c->puerto);

    int fd = crear_conexion(cpu->modulo->logger, c->ip, puerto_str);
    if (fd == -1) return false;

    char* id = string_from_format("CPU_%s", cpu->id_cpu);
    bool ok = realizar_handshake_cliente(fd, id, cpu->modulo->logger, "Memory Stick");
    free(id);

    if (!ok) { liberar_conexion(fd); return false; }

    c->fd = fd;
    return true;
}

bool cpu_leer_fisico(t_cpu_runtime* cpu, int pid, uint32_t dir_fisica, uint32_t tamanio, uint8_t* buffer) {
    uint32_t cursor = dir_fisica;
    uint32_t leidos = 0;

    while (leidos < tamanio) {
        t_cpu_stick_conn* c = cpu_resolver_stick(cpu, cursor);
        if (c == NULL || !cpu_asegurar_conexion_stick(cpu, c)) {
            log_error(cpu->modulo->logger,
                      "PID: %d - No se encontró Memory Stick para dir. física %u", pid, cursor);
            return false;
        }

        uint32_t offset_local = cursor - c->base_global;
        uint32_t disponible   = c->tamanio - offset_local;
        uint32_t a_leer = (tamanio - leidos < disponible) ? tamanio - leidos : disponible;

        op_code op = MS_READ;
        send(c->fd, &op,           sizeof(op_code),  0);
        send(c->fd, &offset_local, sizeof(uint32_t), 0);
        send(c->fd, &a_leer,       sizeof(uint32_t), 0);
        if (recv(c->fd, buffer + leidos, a_leer, MSG_WAITALL) != (ssize_t) a_leer) return false;

        leidos += a_leer;
        cursor += a_leer;
    }

    return true;
}

bool cpu_escribir_fisico(t_cpu_runtime* cpu, int pid, uint32_t dir_fisica, uint32_t tamanio, const uint8_t* buffer) {
    uint32_t cursor   = dir_fisica;
    uint32_t escritos = 0;

    while (escritos < tamanio) {
        t_cpu_stick_conn* c = cpu_resolver_stick(cpu, cursor);
        if (c == NULL || !cpu_asegurar_conexion_stick(cpu, c)) {
            log_error(cpu->modulo->logger,
                      "PID: %d - No se encontró Memory Stick para dir. física %u", pid, cursor);
            return false;
        }

        uint32_t offset_local = cursor - c->base_global;
        uint32_t disponible   = c->tamanio - offset_local;
        uint32_t a_escribir = (tamanio - escritos < disponible) ? tamanio - escritos : disponible;

        op_code op = MS_WRITE;
        send(c->fd, &op,           sizeof(op_code),  0);
        send(c->fd, &offset_local, sizeof(uint32_t), 0);
        send(c->fd, &a_escribir,   sizeof(uint32_t), 0);
        send(c->fd, buffer + escritos, a_escribir,   0);

        op_code ack;
        if (recv(c->fd, &ack, sizeof(op_code), MSG_WAITALL) != sizeof(op_code)) return false;

        escritos += a_escribir;
        cursor   += a_escribir;
    }

    return true;
}


bool cpu_esperar_despacho(t_cpu_runtime* cpu, int* pid) {
    return cpu_recibir_dispatch(cpu->fd_kernel_scheduler, pid);
}

char* cpu_obtener_instruccion(t_cpu_runtime* cpu, int pid, uint32_t pc) {
    if (!cpu_enviar_fetch_request(cpu->fd_kernel_memory, pid, pc))
        return NULL;

    char* instruccion = NULL;

    if (!cpu_recibir_fetch_response(cpu->fd_kernel_memory, &instruccion))
        return NULL;

    return instruccion;
}

bool cpu_enviar_syscall(
    t_cpu_runtime* cpu,
    int pid,
    const char* syscall,
    const char* parametros
) {
    if (!cpu_enviar_syscall_protocol(cpu->fd_kernel_scheduler, pid, syscall, parametros))
        return false;

    cpu->syscall_enviada = true;
    log_info(cpu->modulo->logger, "## (%d) - Solicitó syscall: %s", pid, syscall);
    return true;
}

bool cpu_checkear_interrupcion(t_cpu_runtime* cpu, char** motivo) {
    *motivo = NULL;

    /*
        Peek sin consumir: verifica si el scheduler mandó un PAQUETE (interrupción
        por fin de quantum en RR) sin sacar bytes del buffer.
    */
    int op_code = 0;
    int ret = recv(cpu->fd_kernel_scheduler, &op_code, sizeof(int), MSG_DONTWAIT | MSG_PEEK);
    if (ret <= 0) return false;
    if (op_code != PAQUETE) return false;

    int pid = 0;
    char* syscall    = NULL;
    char* parametros = NULL;

    if (!cpu_recibir_syscall(cpu->fd_kernel_scheduler, &pid, &syscall, &parametros)) {
        free(syscall);
        free(parametros);
        return false;
    }

    if (syscall != NULL)
        *motivo = syscall;

    free(parametros);

    log_info(cpu->modulo->logger, "## Interrupción recibida");
    return true;
}

bool cpu_es_registro_valido(const char* nombre) {
    return strcmp(nombre, "AX") == 0
        || strcmp(nombre, "BX") == 0
        || strcmp(nombre, "CX") == 0
        || strcmp(nombre, "DX") == 0
        || strcmp(nombre, "EAX") == 0
        || strcmp(nombre, "EBX") == 0
        || strcmp(nombre, "ECX") == 0
        || strcmp(nombre, "EDX") == 0
        || strcmp(nombre, "SI") == 0
        || strcmp(nombre, "DI") == 0
        || strcmp(nombre, "PC") == 0;
}

uint32_t cpu_obtener_valor_registro(t_registros_cpu* registro, const char* nombre) {
    if (strcmp(nombre, "AX") == 0) return registro->ax;
    if (strcmp(nombre, "BX") == 0) return registro->bx;
    if (strcmp(nombre, "CX") == 0) return registro->cx;
    if (strcmp(nombre, "DX") == 0) return registro->dx;
    if (strcmp(nombre, "EAX") == 0) return registro->eax;
    if (strcmp(nombre, "EBX") == 0) return registro->ebx;
    if (strcmp(nombre, "ECX") == 0) return registro->ecx;
    if (strcmp(nombre, "EDX") == 0) return registro->edx;
    if (strcmp(nombre, "SI") == 0) return registro->si;
    if (strcmp(nombre, "DI") == 0) return registro->di;
    if (strcmp(nombre, "PC") == 0) return registro->pc;

    return 0;
}

void cpu_asignar_valor_registro(t_registros_cpu* registro, const char* nombre, uint32_t valor) {
    if      (strcmp(nombre, "AX")  == 0) registro->ax  = (uint8_t) valor;
    else if (strcmp(nombre, "BX")  == 0) registro->bx  = (uint8_t) valor;
    else if (strcmp(nombre, "CX")  == 0) registro->cx  = (uint8_t) valor;
    else if (strcmp(nombre, "DX")  == 0) registro->dx  = (uint8_t) valor;
    else if (strcmp(nombre, "EAX") == 0) registro->eax = valor;
    else if (strcmp(nombre, "EBX") == 0) registro->ebx = valor;
    else if (strcmp(nombre, "ECX") == 0) registro->ecx = valor;
    else if (strcmp(nombre, "EDX") == 0) registro->edx = valor;
    else if (strcmp(nombre, "SI")  == 0) registro->si  = valor;
    else if (strcmp(nombre, "DI")  == 0) registro->di  = valor;
    else if (strcmp(nombre, "PC")  == 0) registro->pc  = valor;
}

/* Returns the byte size of a register (1 for 8-bit, 4 for 32-bit). */
static uint32_t cpu_tamanio_registro(const char* nombre) {
    if (strcmp(nombre, "AX") == 0 || strcmp(nombre, "BX") == 0 ||
        strcmp(nombre, "CX") == 0 || strcmp(nombre, "DX") == 0)
        return 1;
    return 4;
}

static bool ejecutar_set(t_cpu_runtime* cpu, char** partes) {
    if (partes[1] == NULL || partes[2] == NULL) return false;

    uint32_t valor = (uint32_t) strtoul(partes[2], NULL, 10);
    cpu_asignar_valor_registro(&cpu->contexto_actual.registros, partes[1], valor);
    return true;
}

static bool ejecutar_sum(t_cpu_runtime* cpu, char** partes) {
    if (partes[1] == NULL || partes[2] == NULL) return false;

    uint32_t destino = cpu_obtener_valor_registro(&cpu->contexto_actual.registros, partes[1]);
    uint32_t origen  = cpu_obtener_valor_registro(&cpu->contexto_actual.registros, partes[2]);

    cpu_asignar_valor_registro(&cpu->contexto_actual.registros, partes[1], destino + origen);
    return true;
}

static bool ejecutar_sub(t_cpu_runtime* cpu, char** partes) {
    if (partes[1] == NULL || partes[2] == NULL) return false;

    uint32_t destino = cpu_obtener_valor_registro(&cpu->contexto_actual.registros, partes[1]);
    uint32_t origen  = cpu_obtener_valor_registro(&cpu->contexto_actual.registros, partes[2]);

    cpu_asignar_valor_registro(&cpu->contexto_actual.registros, partes[1], destino - origen);
    return true;
}

static bool ejecutar_jnz(t_cpu_runtime* cpu, char** partes) {
    if (partes[1] == NULL || partes[2] == NULL) return false;

    uint32_t valor = cpu_obtener_valor_registro(&cpu->contexto_actual.registros, partes[1]);
    if (valor != 0) {
        cpu_asignar_valor_registro(
            &cpu->contexto_actual.registros,
            "PC",
            (uint32_t) strtoul(partes[2], NULL, 10)
        );
        return true;
    }

    return false;
}

static bool ejecutar_mov_in(t_cpu_runtime* cpu, int pid, char** partes) {
    if (partes[1] == NULL) return false;

    uint32_t dir_logica = cpu->contexto_actual.registros.si;
    uint32_t tamanio    = cpu_tamanio_registro(partes[1]);

    bool     seg_fault  = false;
    uint32_t dir_fisica = mmu_traducir(cpu->segmentos, cpu->n_segmentos,
                                       cpu->segment_max_size,
                                       dir_logica, tamanio, &seg_fault);

    if (seg_fault) {
        log_info(cpu->modulo->logger,
                 "## PID: %d - Segmentation Fault - Dir. Lógica: %u", pid, dir_logica);
        cpu_enviar_syscall(cpu, pid, "SEG_FAULT", NULL);
        return false;
    }

    uint8_t buffer[4] = {0};
    if (!cpu_leer_fisico(cpu, pid, dir_fisica, tamanio, buffer))
        return false;

    uint32_t valor = 0;
    memcpy(&valor, buffer, tamanio);
    cpu_asignar_valor_registro(&cpu->contexto_actual.registros, partes[1], valor);

    log_info(cpu->modulo->logger,
             "PID: %d - Acción: LEER - Dirección Física: %u - Valor: %u",
             pid, dir_fisica, valor);

    return true;
}

static bool ejecutar_mov_out(t_cpu_runtime* cpu, int pid, char** partes) {
    if (partes[1] == NULL) return false;

    uint32_t dir_logica = cpu->contexto_actual.registros.di;
    uint32_t tamanio    = cpu_tamanio_registro(partes[1]);

    bool     seg_fault  = false;
    uint32_t dir_fisica = mmu_traducir(cpu->segmentos, cpu->n_segmentos,
                                       cpu->segment_max_size,
                                       dir_logica, tamanio, &seg_fault);

    if (seg_fault) {
        log_info(cpu->modulo->logger,
                 "## PID: %d - Segmentation Fault - Dir. Lógica: %u", pid, dir_logica);
        cpu_enviar_syscall(cpu, pid, "SEG_FAULT", NULL);
        return false;
    }

    uint32_t valor = cpu_obtener_valor_registro(&cpu->contexto_actual.registros, partes[1]);
    uint8_t  buffer[4] = {0};
    memcpy(buffer, &valor, tamanio);

    log_info(cpu->modulo->logger,
             "PID: %d - Acción: ESCRIBIR - Dirección Física: %u - Valor: %u",
             pid, dir_fisica, valor);

    return cpu_escribir_fisico(cpu, pid, dir_fisica, tamanio, buffer);
}

static bool ejecutar_copy_mem(t_cpu_runtime* cpu, int pid, char** partes) {
    if (partes[1] == NULL) return false;

    uint32_t tamanio = cpu_obtener_valor_registro(&cpu->contexto_actual.registros, partes[1]);
    uint32_t dir_src = cpu->contexto_actual.registros.si;
    uint32_t dir_dst = cpu->contexto_actual.registros.di;

    bool     seg_fault = false;
    uint32_t fis_src   = mmu_traducir(cpu->segmentos, cpu->n_segmentos,
                                       cpu->segment_max_size,
                                       dir_src, tamanio, &seg_fault);
    if (seg_fault) {
        log_info(cpu->modulo->logger,
                 "## PID: %d - Segmentation Fault - Dir. Lógica: %u", pid, dir_src);
        cpu_enviar_syscall(cpu, pid, "SEG_FAULT", NULL);
        return false;
    }

    uint32_t fis_dst = mmu_traducir(cpu->segmentos, cpu->n_segmentos,
                                     cpu->segment_max_size,
                                     dir_dst, tamanio, &seg_fault);
    if (seg_fault) {
        log_info(cpu->modulo->logger,
                 "## PID: %d - Segmentation Fault - Dir. Lógica: %u", pid, dir_dst);
        cpu_enviar_syscall(cpu, pid, "SEG_FAULT", NULL);
        return false;
    }

    uint8_t* buffer = malloc(tamanio);
    if (!buffer) return false;

    if (!cpu_leer_fisico(cpu, pid, fis_src, tamanio, buffer)) {
        free(buffer);
        return false;
    }
    log_info(cpu->modulo->logger,
             "PID: %d - Acción: LEER - Dirección Física: %u - Valor: %u",
             pid, fis_src, tamanio);

    bool ok = cpu_escribir_fisico(cpu, pid, fis_dst, tamanio, buffer);
    log_info(cpu->modulo->logger,
             "PID: %d - Acción: ESCRIBIR - Dirección Física: %u - Valor: %u",
             pid, fis_dst, tamanio);

    free(buffer);
    return ok;
}

bool cpu_ejecutar_instruccion(t_cpu_runtime* cpu, int pid, char* instruccion) {
    if (instruccion == NULL) return false;

    loggear_instruccion(cpu, pid, instruccion);

    char** partes = string_split(instruccion, " ");
    if (partes == NULL || partes[0] == NULL) {
        liberar_vector_strings(partes);
        return false;
    }

    bool modificar_pc = true;
    bool continuar    = true;

    if (strcmp(partes[0], "NOOP") == 0) {
        continuar = true;
    } else if (strcmp(partes[0], "SET") == 0) {
        continuar = ejecutar_set(cpu, partes);
    } else if (strcmp(partes[0], "SUM") == 0) {
        continuar = ejecutar_sum(cpu, partes);
    } else if (strcmp(partes[0], "SUB") == 0) {
        continuar = ejecutar_sub(cpu, partes);
    } else if (strcmp(partes[0], "JNZ") == 0) {
        modificar_pc = !ejecutar_jnz(cpu, partes);
        continuar    = true;
    } else if (strcmp(partes[0], "MOV_IN") == 0) {
        continuar = ejecutar_mov_in(cpu, pid, partes);
    } else if (strcmp(partes[0], "MOV_OUT") == 0) {
        continuar = ejecutar_mov_out(cpu, pid, partes);
    } else if (strcmp(partes[0], "COPY_MEM") == 0) {
        continuar = ejecutar_copy_mem(cpu, pid, partes);
    } else if (strcmp(partes[0], "SLEEP") == 0) {
        continuar = cpu_enviar_syscall(cpu, pid, "SLEEP", partes[1]);
    } else if (strcmp(partes[0], "STDOUT") == 0) {
        // STDOUT (Registro Dirección Lógica, Registro Tamaño): hay que resolver
        // los registros a sus valores, igual que en MOV_IN/MOV_OUT. Antes se
        // mandaba el nombre del registro tal cual ("AX"), que el Scheduler
        // interpreta con atoi() -> siempre 0.
        uint32_t dir_logica = cpu_obtener_valor_registro(&cpu->contexto_actual.registros, partes[1]);
        uint32_t tamanio    = cpu_obtener_valor_registro(&cpu->contexto_actual.registros, partes[2]);
        char* parametros = string_from_format("%u|%u", dir_logica, tamanio);
        continuar = cpu_enviar_syscall(cpu, pid, "STDOUT", parametros);
        free(parametros);
    } else if (strcmp(partes[0], "STDIN") == 0) {
        uint32_t dir_logica = cpu_obtener_valor_registro(&cpu->contexto_actual.registros, partes[1]);
        uint32_t tamanio    = cpu_obtener_valor_registro(&cpu->contexto_actual.registros, partes[2]);
        char* parametros = string_from_format("%u|%u", dir_logica, tamanio);
        continuar = cpu_enviar_syscall(cpu, pid, "STDIN", parametros);
        free(parametros);
    } else if (strcmp(partes[0], "MUTEX_CREATE") == 0) {
        continuar = cpu_enviar_syscall(cpu, pid, "MUTEX_CREATE", partes[1]);
    } else if (strcmp(partes[0], "MUTEX_LOCK") == 0) {
        continuar = cpu_enviar_syscall(cpu, pid, "MUTEX_LOCK", partes[1]);
    } else if (strcmp(partes[0], "MUTEX_UNLOCK") == 0) {
        continuar = cpu_enviar_syscall(cpu, pid, "MUTEX_UNLOCK", partes[1]);
    } else if (strcmp(partes[0], "MEM_ALLOC") == 0) {
        char* parametros = string_from_format("%s|%s", partes[1], partes[2]);
        continuar = cpu_enviar_syscall(cpu, pid, "MEM_ALLOC", parametros);
        free(parametros);
    } else if (strcmp(partes[0], "MEM_FREE") == 0) {
        continuar = cpu_enviar_syscall(cpu, pid, "MEM_FREE", partes[1]);
    } else if (strcmp(partes[0], "INIT_PROC") == 0) {
        char* parametros = string_from_format("%s|%s", partes[1], partes[2]);
        continuar = cpu_enviar_syscall(cpu, pid, "INIT_PROC", parametros);
        free(parametros);
    } else if (strcmp(partes[0], "EXIT") == 0) {
        continuar    = cpu_enviar_syscall(cpu, pid, "EXIT", NULL);
        modificar_pc = false;
    } else {
        continuar = false;
    }

    if (continuar && modificar_pc) {
        cpu_asignar_valor_registro(
            &cpu->contexto_actual.registros,
            "PC",
            cpu->contexto_actual.registros.pc + 1
        );
    }

    liberar_vector_strings(partes);
    return continuar;
}

static void cargar_context(t_registros_cpu* dst, const t_km_context_body* src) {
    dst->ax  = src->ax;  dst->bx  = src->bx;
    dst->cx  = src->cx;  dst->dx  = src->dx;
    dst->eax = src->eax; dst->ebx = src->ebx;
    dst->ecx = src->ecx; dst->edx = src->edx;
    dst->si  = src->si;  dst->di  = src->di;
    dst->pc  = src->pc;
}

static void guardar_context(t_km_context_body* dst, const t_registros_cpu* src) {
    dst->ax  = src->ax;  dst->bx  = src->bx;
    dst->cx  = src->cx;  dst->dx  = src->dx;
    dst->eax = src->eax; dst->ebx = src->ebx;
    dst->ecx = src->ecx; dst->edx = src->edx;
    dst->si  = src->si;  dst->di  = src->di;
    dst->pc  = src->pc;
}

static void cpu_recibir_desalojo(t_cpu_runtime* cpu) {
    int pid;
    char* syscall    = NULL;
    char* parametros = NULL;
    cpu_recibir_syscall(cpu->fd_kernel_scheduler, &pid, &syscall, &parametros);
    free(syscall);
    free(parametros);
}

bool cpu_ejecutar_proceso(t_cpu_runtime* cpu, int pid) {
    cpu->contexto_actual.pid    = pid;
    cpu->contexto_actual.activo = true;
    cpu->syscall_enviada        = false;

    /* Receive context + segment table from Kernel Memory */
    free(cpu->segmentos);
    cpu->segmentos   = NULL;
    cpu->n_segmentos = 0;

    t_km_context_body ctx;
    t_km_segment_descriptor* segs    = NULL;
    uint32_t                  n_segs = 0;

    if (cpu_enviar_get_context(cpu->fd_kernel_memory, pid) &&
        cpu_recibir_context_response_con_segmentos(cpu->fd_kernel_memory, &ctx, &segs, &n_segs)) {

        cargar_context(&cpu->contexto_actual.registros, &ctx);
        cpu->segmentos   = segs;
        cpu->n_segmentos = n_segs;

        /* Log segment table */
        for (uint32_t i = 0; i < n_segs; i++) {
            log_info(cpu->modulo->logger,
                     "## PID: %d - Tabla de Segmentos: %u:%u/%u",
                     pid, segs[i].id_segmento, segs[i].base, segs[i].limite);
        }

    } else {
        log_error(cpu->modulo->logger, "## PID: %d - Error obteniendo contexto de K-Memory", pid);
        memset(&cpu->contexto_actual.registros, 0, sizeof(t_registros_cpu));
    }

    bool resultado = true;

    while (cpu->contexto_actual.activo) {
        char* instruccion = cpu_obtener_instruccion(cpu, pid, cpu->contexto_actual.registros.pc);
        if (instruccion == NULL) {
            log_error(cpu->modulo->logger, "## PID: %d - Error obteniendo instrucción", pid);
            resultado = false;
            break;
        }

        if (strlen(instruccion) == 0 || strcmp(instruccion, "EXIT") == 0) {
            free(instruccion);
            cpu_enviar_syscall(cpu, pid, "EXIT", NULL);
            cpu_recibir_desalojo(cpu);
            cpu->contexto_actual.activo = false;
            break;
        }

        bool ok = cpu_ejecutar_instruccion(cpu, pid, instruccion);
        free(instruccion);

        if (!ok) {
            /* SEG_FAULT path: syscall was already sent to scheduler */
            if (cpu->syscall_enviada) {
                cpu->syscall_enviada = false;
                cpu_recibir_desalojo(cpu);
                cpu->contexto_actual.activo = false;
                break;
            }
            log_error(cpu->modulo->logger, "## PID: %d - Error ejecutando instrucción", pid);
            resultado = false;
            break;
        }

        if (cpu->syscall_enviada) {
            cpu->syscall_enviada = false;
            cpu_recibir_desalojo(cpu);
            cpu->contexto_actual.activo = false;
            break;
        }

        char* motivo = NULL;
        if (cpu_checkear_interrupcion(cpu, &motivo)) {
            if (motivo != NULL) free(motivo);
            cpu->contexto_actual.activo = false;
            break;
        }
    }

    t_km_context_body ctx_guardar;
    guardar_context(&ctx_guardar, &cpu->contexto_actual.registros);
    cpu_enviar_set_context(cpu->fd_kernel_memory, pid, &ctx_guardar);
    cpu_recibir_set_context_ack(cpu->fd_kernel_memory);

    return resultado;
}

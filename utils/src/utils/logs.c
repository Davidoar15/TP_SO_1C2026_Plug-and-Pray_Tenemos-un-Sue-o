#include "logs.h"

#define LOGS_DIR "logs"

static int es_archivo_log(const char* nombre) {
    size_t len = strlen(nombre);
    return len >= 4 && strcmp(nombre + len - 4, ".log") == 0;
}

char* generar_timestamp_log(void) {
    time_t ahora = time(NULL);
    struct tm tm_local;
    localtime_r(&ahora, &tm_local);

    char* timestamp = malloc(20);
    if (timestamp == NULL) {
        perror("Error al reservar memoria para timestamp");
        exit(EXIT_FAILURE);
    }

    strftime(timestamp, 20, "%Y-%m-%d_%H:%M:%S", &tm_local);
    return timestamp;
}

void archivar_logs_previos_de_instancia(const char* prefijo_instancia) {
    mkdir(LOGS_DIR, 0755);

    DIR* dir = opendir(LOGS_DIR);
    if (dir == NULL) {
        return;
    }

    struct dirent* entrada;
    while ((entrada = readdir(dir)) != NULL) {
        const char* nombre = entrada->d_name;

        if (!string_starts_with((char*)nombre, (char*)prefijo_instancia)) continue;
        if (!es_archivo_log(nombre)) continue;
        if (string_starts_with((char*)nombre, "old_")) continue;

        time_t ahora = time(NULL);
        char* path_actual = string_from_format("%s/%s", LOGS_DIR, nombre);
        char* nuevo_nombre = string_from_format("%s/old_%ld_%s", LOGS_DIR, (long)ahora, nombre);
        if (rename(path_actual, nuevo_nombre) != 0 && errno != ENOENT) {
            perror("No se pudo renombrar log viejo");
        }
        free(path_actual);
        free(nuevo_nombre);
    }

    closedir(dir);
}

char* crear_ruta_log_instancia(const char* prefijo_instancia) {
    archivar_logs_previos_de_instancia(prefijo_instancia);
    char* timestamp = generar_timestamp_log();
    char* path_log = string_from_format("%s/%s_%s.log", LOGS_DIR, prefijo_instancia, timestamp);
    free(timestamp);
    return path_log;
}

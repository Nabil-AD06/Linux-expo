function filter_by_project(tag, timestamp, record)

    local project_name = os.getenv("PROJECT_NAME")

    if not project_name or project_name == "" then
        return -1, timestamp, record
    end

    -- Cas 1 : l'événement est déjà structuré (si un Parser est configuré)
    local actor = record["Actor"]

    if type(actor) == "table" and type(actor["Attributes"]) == "table" then

        if actor["Attributes"]["com.docker.compose.project"] == project_name then
            return 0, timestamp, record
        end

        return -1, timestamp, record
    end

    -- Cas 2 (celui du plugin docker_events par défaut) :
    -- tout l'événement est un texte JSON dans la clé "message"
    local message = record["message"]

    if type(message) ~= "string" then
        return -1, timestamp, record
    end

    -- Bruit des healthchecks : exec_create / exec_start / exec_die.
    -- L'information utile arrive via les événements health_status.
    if message:find('"Action"%s*:%s*"exec_') then
        return -1, timestamp, record
    end

    -- Échapper les caractères spéciaux du nom du projet
    local escaped_project = project_name:gsub(
        "([%^%$%(%)%%%.%[%]%*%+%-%?])",
        "%%%1"
    )

    local pattern =
        '"com%.docker%.compose%.project"%s*:%s*"' ..
        escaped_project .. '"'

    if message:find(pattern) then
        return 0, timestamp, record
    end

    return -1, timestamp, record
end
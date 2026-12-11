
function filter_by_project(tag, timestamp, record)

    local project_name = os.getenv("PROJECT_NAME")

    if not project_name or project_name == "" then
        return -1, timestamp, record
    end

    -- Read Docker Compose labels directly
    local actor = record["Actor"]

    if type(actor) ~= "table" then
        return -1, timestamp, record
    end

    local attributes = actor["Attributes"]

    if type(attributes) ~= "table" then
        return -1, timestamp, record
    end

    local event_project =
        attributes["com.docker.compose.project"]

    if event_project == project_name then
        return 0, timestamp, record
    end

    return -1, timestamp, record
end


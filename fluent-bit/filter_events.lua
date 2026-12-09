
function filter_by_project(tag, timestamp, record)

    local project_name = os.getenv("PROJECT_NAME")

    if not project_name or project_name == "" then
        return -1, timestamp, record
    end

    local message = record["message"]

    if type(message) ~= "string" then
        return -1, timestamp, record
    end

    -- Escape special Lua pattern characters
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

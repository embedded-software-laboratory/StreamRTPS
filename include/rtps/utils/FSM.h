
#pragma once
#include <vector>
#include <functional>
#include <mutex>

struct FSM {
    using State = int;
    using Event = int;
    using Callback = std::function<Event(State from, Event event, State to)>;

    struct Transition {
        State from;
        Event event;
        State to;
        Callback action;
    };

    State current{};
    std::vector<Transition> table;
    std::mutex* mutex;

    FSM() = default;

    explicit FSM(State initial, std::vector<Transition> t)
        : current(initial), table(std::move(t)) {
            mutex = new std::mutex();
        }

    bool step(Event e) {
        std::lock_guard<std::mutex> lock(*mutex);
        Event next = e;
        while (next != 0){
            for (const auto& tr : table) {
                if (tr.from == current && tr.event == next) {
                    if (tr.action){
                        next = tr.action(tr.from, tr.event, tr.to);
                    } 
                    current = tr.to;
                    break;
                }
            }

        }
        return false;
    }
};

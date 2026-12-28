-module(optional_scalar_tests).
-include_lib("eunit/include/eunit.hrl").

%% A scalar declared `= null` is optional, as in the flatbuffers spec: an
%% absent field reads as `undefined` rather than its type's zero, and a
%% present value is written, zero included.

schema() ->
    {ok, Schema} = flatbuferl:parse_schema(
        "enum Color : byte { Red, Green }\n"
        "table T {\n"
        "  opt: ulong = null;\n"
        "  plain: ulong;\n"
        "  five: int = 5;\n"
        "  hue: Color = null;\n"
        "}\n"
        "root_type T;\n"
    ),
    Schema.

encode(Map) ->
    iolist_to_binary(flatbuferl:from_map(Map, schema())).

decode(Bin) ->
    flatbuferl:new(Bin, schema()).

an_absent_optional_scalar_reads_as_undefined_test() ->
    Ctx = decode(encode(#{})),
    ?assertEqual(undefined, flatbuferl_fetch:fetch(Ctx, [opt])),
    ?assertEqual(undefined, flatbuferl_fetch:fetch(Ctx, [hue])),
    ?assertEqual(absent, flatbuferl:get(Ctx, [opt], absent)),
    ?assertNot(flatbuferl:has(Ctx, [opt])),
    ?assertEqual(#{plain => 0, five => 5}, flatbuferl:to_map(Ctx)).

an_optional_scalar_at_its_types_zero_is_written_test() ->
    Ctx = decode(encode(#{opt => 0, hue => 'Red'})),
    ?assertEqual(0, flatbuferl_fetch:fetch(Ctx, [opt])),
    ?assertEqual('Red', flatbuferl_fetch:fetch(Ctx, [hue])),
    ?assert(flatbuferl:has(Ctx, [opt])),
    ?assertEqual(
        #{opt => 0, hue => 'Red', plain => 0, five => 5}, flatbuferl:to_map(Ctx)
    ).

an_optional_scalar_round_trips_test() ->
    Ctx = decode(encode(#{opt => 7000, hue => 'Green'})),
    ?assertEqual(7000, flatbuferl:get(Ctx, [opt])),
    ?assertEqual('Green', flatbuferl:get(Ctx, [hue])).

%% Only an optional scalar keeps its zero on the wire. A scalar with a default
%% is still left out when it holds that default.
only_an_optional_scalar_writes_its_zero_test() ->
    ?assertEqual(encode(#{}), encode(#{plain => 0, five => 5})),
    ?assertNotEqual(encode(#{}), encode(#{opt => 0})).

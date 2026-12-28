a.{1+walk}(.e);
a.{1..3+levels+prune=(role = "vp")}(->knows->person);
a.{..+path+until=$t+acyclic}(->knows->person);
a.{..+path+until=[b:1, b:2]+limit=3+each}(->knows->person);
a.{..+shortest+until=(role = "vp")+ranks=1}(.manager);
a.{..+shortest=$t+weight=(array::at($path, -2).km)+heuristic=(geo::distance($next.loc, $target.loc))+budget=100}(->road->city);
a.{..+collect+weight=1+budget=2.5+inclusive}(->road->city);
a.{..+path+simple+until=a:1}(->paid->account);
a.{..
	+collect
	+weight=($e.km)
	+budget=45
}(
	->($e = road)->city
);
a.{..
	+collect
	+prune=(closed)
}
->road->city;
